"""Validation Engine for pre/post ingestion checks"""

from pyspark.sql import SparkSession, DataFrame
from pyspark.sql.types import StructType
from typing import Dict, Any, List
import logging


class ValidationError(Exception):
    """Custom exception for validation failures"""
    pass


class ValidationEngine:
    """Executes validation rules with fail-fast behavior"""

    def __init__(self, spark: SparkSession, validation_config: Dict[str, Any]):
        """
        Initialize validation engine

        Args:
            spark: SparkSession instance
            validation_config: Validation configuration
        """
        self.spark = spark
        self.config = validation_config
        self.logger = logging.getLogger(__name__)
        self.fail_on_error = validation_config.get('fail_on_error', True)

    def validate_schema_pre_extraction(
        self,
        source_table: str,
        target_table: str,
        connector
    ):
        """
        Validate schema before extraction (pre-check)

        Args:
            source_table: Source table name
            target_table: Target table name (catalog.schema.table)
            connector: JDBCConnector instance

        Raises:
            ValidationError: If validation fails and fail_on_error is True
        """
        if not self.config.get('schema', {}).get('enabled', False):
            self.logger.info("Schema validation disabled")
            return

        try:
            self.logger.info(f"Validating schema compatibility: {source_table} -> {target_table}")

            # Get source schema
            source_schema = connector.get_table_schema(source_table)
            source_columns = {f.name: str(f.dataType) for f in source_schema.fields}

            # Check if target exists
            try:
                target_df = self.spark.table(target_table)
                target_schema = target_df.schema
                target_columns = {f.name: str(f.dataType) for f in target_schema.fields}

                # Validate required columns
                schema_config = self.config.get('schema', {})
                required_columns = schema_config.get('required_columns', [])

                if required_columns:
                    missing = set(required_columns) - set(source_columns.keys())
                    if missing:
                        self._fail_fast(
                            'SCHEMA_MISSING_COLUMNS',
                            f"Required columns missing in source: {missing}",
                            None
                        )

                # Check data type compatibility for common columns
                if schema_config.get('check_datatypes', True):
                    for col in set(source_columns.keys()) & set(target_columns.keys()):
                        if source_columns[col] != target_columns[col]:
                            self.logger.warning(
                                f"Data type mismatch for '{col}': "
                                f"source={source_columns[col]}, target={target_columns[col]}"
                            )
                            # Note: Not failing here as Delta can handle some type conversions

                self.logger.info("Schema validation PASSED")

            except Exception:
                # Target doesn't exist - validate only source schema
                self.logger.info(f"Target table {target_table} doesn't exist - first load")

                # Still check required columns exist in source
                schema_config = self.config.get('schema', {})
                required_columns = schema_config.get('required_columns', [])

                if required_columns:
                    missing = set(required_columns) - set(source_columns.keys())
                    if missing:
                        self._fail_fast(
                            'SCHEMA_MISSING_COLUMNS',
                            f"Required columns missing in source: {missing}",
                            None
                        )

        except ValidationError:
            raise
        except Exception as e:
            self.logger.error(f"Schema validation error: {str(e)}")
            if self.fail_on_error:
                raise

    def validate_row_count(
        self,
        source_count: int,
        target_count: int,
        tolerance: int = 0,
        tolerance_percent: float = None
    ):
        """
        Validate row count reconciliation (post-load)

        Args:
            source_count: Number of rows extracted from source
            target_count: Number of rows in target after load
            tolerance: Allowed absolute difference (default: 0 for exact match)
            tolerance_percent: Allowed percentage difference (overrides absolute tolerance if provided)

        Raises:
            ValidationError: If counts don't match within tolerance
        """
        if not self.config.get('row_count', {}).get('enabled', True):
            self.logger.info("Row count validation disabled")
            return

        difference = abs(source_count - target_count)

        # Use tolerance_percent from config if not provided as parameter
        if tolerance_percent is None:
            tolerance_percent = self.config.get('row_count', {}).get('tolerance_percent')

        # Calculate effective tolerance
        if tolerance_percent is not None:
            # Use percentage-based tolerance
            calculated_tolerance = int((tolerance_percent / 100.0) * source_count)
            effective_tolerance = max(tolerance, calculated_tolerance)
            tolerance_msg = f"{tolerance_percent}% of {source_count} = {calculated_tolerance} rows (absolute minimum: {tolerance})"
        else:
            # Use absolute tolerance
            effective_tolerance = tolerance
            tolerance_msg = f"{tolerance} rows (absolute)"

        if difference > effective_tolerance:
            self._fail_fast(
                'ROW_COUNT_MISMATCH',
                f"Source: {source_count}, Target: {target_count}, Difference: {difference}",
                f"Allowed tolerance: {tolerance_msg}"
            )

        self.logger.info(
            f"Row count validation PASSED - Source: {source_count}, Target: {target_count}, "
            f"Difference: {difference}, Allowed: {tolerance_msg}"
        )

    def _fail_fast(self, validation_name: str, actual: str, expected: str):
        """
        Centralized failure handler with fail-fast behavior

        Args:
            validation_name: Name of failed validation
            actual: Actual value/state
            expected: Expected value/state

        Raises:
            ValidationError: Always raises if fail_on_error is True
        """
        error_msg = f"Validation FAILED: {validation_name}\n"
        error_msg += f"  Actual: {actual}\n"
        if expected:
            error_msg += f"  Expected: {expected}\n"

        self.logger.error(error_msg)

        if self.fail_on_error:
            raise ValidationError(error_msg)
        else:
            self.logger.warning("Continuing despite validation failure (fail_on_error=False)")

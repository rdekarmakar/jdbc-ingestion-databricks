"""Schema Handler for managing schema evolution"""

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.types import StructType
from typing import Dict, Any
import logging


class SchemaHandler:
    """Handles schema evolution and type mapping"""

    def __init__(self, spark: SparkSession, evolution_mode: str = 'strict'):
        """
        Initialize schema handler

        Args:
            spark: SparkSession instance
            evolution_mode: Schema evolution mode ('strict', 'merge', 'overwrite')
        """
        self.spark = spark
        self.evolution_mode = evolution_mode
        self.logger = logging.getLogger(__name__)

    def get_write_mode(self) -> str:
        """
        Get the appropriate write mode based on evolution mode

        Returns:
            Write mode string for Spark writer
        """
        mode_mapping = {
            'strict': 'errorifexists',
            'merge': 'append',
            'overwrite': 'overwrite'
        }
        return mode_mapping.get(self.evolution_mode, 'errorifexists')

    def get_merge_schema_option(self) -> bool:
        """
        Determine if schema merge should be enabled

        Returns:
            True if schema merging is enabled
        """
        return self.evolution_mode == 'merge'

    def get_overwrite_schema_option(self) -> bool:
        """
        Determine if schema overwrite should be enabled

        Returns:
            True if schema overwrite is enabled
        """
        return self.evolution_mode == 'overwrite'

    def validate_schema_compatibility(
        self,
        source_schema: StructType,
        target_table: str
    ) -> bool:
        """
        Validate schema compatibility between source and target

        Args:
            source_schema: Source DataFrame schema
            target_table: Target table name (catalog.schema.table)

        Returns:
            True if schemas are compatible
        """
        try:
            # Check if target table exists
            target_df = self.spark.table(target_table)
            target_schema = target_df.schema

            if self.evolution_mode == 'strict':
                # In strict mode, schemas must match exactly
                if source_schema != target_schema:
                    self.logger.error(
                        f"Schema mismatch in strict mode.\n"
                        f"Source: {source_schema}\n"
                        f"Target: {target_schema}"
                    )
                    return False

            elif self.evolution_mode == 'merge':
                # In merge mode, new columns are allowed
                source_fields = {f.name: f.dataType for f in source_schema.fields}
                target_fields = {f.name: f.dataType for f in target_schema.fields}

                # Check if source has columns not in target
                new_columns = set(source_fields.keys()) - set(target_fields.keys())
                if new_columns:
                    self.logger.info(f"New columns detected: {new_columns}")

                # Check for data type mismatches in common columns
                for col in set(source_fields.keys()) & set(target_fields.keys()):
                    if source_fields[col] != target_fields[col]:
                        self.logger.warning(
                            f"Data type mismatch for column '{col}': "
                            f"source={source_fields[col]}, target={target_fields[col]}"
                        )

            self.logger.info("Schema compatibility check passed")
            return True

        except Exception as e:
            # Table doesn't exist - this is fine for initial load
            self.logger.info(f"Target table doesn't exist yet: {target_table}")
            return True

    def apply_column_mapping(
        self,
        df: DataFrame,
        column_mapping: Dict[str, str]
    ) -> DataFrame:
        """
        Apply column name mapping to DataFrame

        Args:
            df: Source DataFrame
            column_mapping: Dictionary mapping source column names to target names

        Returns:
            DataFrame with renamed columns
        """
        if not column_mapping:
            return df

        for source_col, target_col in column_mapping.items():
            if source_col in df.columns:
                df = df.withColumnRenamed(source_col, target_col)
                self.logger.info(f"Renamed column: {source_col} -> {target_col}")

        return df

    def apply_transformations(
        self,
        df: DataFrame,
        transformations: Dict[str, str]
    ) -> DataFrame:
        """
        Apply SQL transformations to columns

        Args:
            df: Source DataFrame
            transformations: Dictionary of column -> SQL expression mappings

        Returns:
            DataFrame with transformations applied
        """
        if not transformations:
            return df

        from pyspark.sql.functions import expr

        for col_name, sql_expr in transformations.items():
            try:
                # Validate that column name is safe
                if not col_name or not isinstance(col_name, str):
                    raise ValueError(f"Invalid column name: {col_name}")

                # Validate that expression is not empty
                if not sql_expr or not isinstance(sql_expr, str):
                    raise ValueError(f"Invalid SQL expression for column {col_name}")

                # Use expr() function which is safer than executing arbitrary SQL
                # This still evaluates SQL expressions but within the DataFrame context
                df = df.withColumn(col_name, expr(sql_expr))
                self.logger.info(f"Applied transformation to {col_name}: {sql_expr}")

            except Exception as e:
                self.logger.error(f"Error applying transformation to {col_name}: {str(e)}")
                raise RuntimeError(
                    f"Failed to apply transformation to column {col_name} with expression: {sql_expr}"
                ) from e

        return df

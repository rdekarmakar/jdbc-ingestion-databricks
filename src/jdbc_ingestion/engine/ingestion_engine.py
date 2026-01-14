"""Main Ingestion Engine orchestrating the data flow"""

from pyspark.sql import SparkSession, DataFrame
from typing import Dict, Any, Optional
import logging
import uuid
import os
import traceback
from datetime import datetime

from ..config.config_manager import ConfigManager
from ..connectors.jdbc_connector import JDBCConnector
from .schema_handler import SchemaHandler
from .watermark_manager import WatermarkManager
from ..audit.audit_manager import AuditManager
from ..validation.validator import ValidationEngine


class IngestionEngine:
    """Main engine for orchestrating JDBC to Databricks ingestion"""

    def __init__(self, config_manager: ConfigManager, spark: SparkSession):
        """
        Initialize ingestion engine

        Args:
            config_manager: Configuration manager instance
            spark: SparkSession instance
        """
        self.config = config_manager
        self.spark = spark
        self.logger = logging.getLogger(__name__)

        # Initialize components
        jdbc_url = self.config.get_jdbc_url()
        jdbc_properties = self.config.get_jdbc_properties()
        self.connector = JDBCConnector(spark, jdbc_url, jdbc_properties)

        target_config = self.config.get_target_config()
        schema_mode = self.config.get_schema_evolution_mode()
        self.schema_handler = SchemaHandler(spark, schema_mode)

        self.watermark_manager = WatermarkManager(
            spark,
            target_config['catalog'],
            target_config['schema']
        )

        # Initialize audit and validation components
        self.validation_config = self.config.get_validation_config()

        self.audit_manager = AuditManager(
            spark,
            target_config['catalog'],
            target_config['schema']
        )

        self.validator = ValidationEngine(spark, self.validation_config)

    def run(self):
        """Execute the ingestion process with audit tracking"""
        # Generate job metadata
        job_id = str(uuid.uuid4())
        ingestion_config = self.config.get_ingestion_config()
        source_config = self.config.get_source_config()
        target_config = self.config.get_target_config()

        source_system = source_config.get('name', source_config['type'])
        source_table = ingestion_config.get('source_table', 'custom_query')
        target_table = f"{target_config['catalog']}.{target_config['schema']}.{target_config['table']}"
        mode = ingestion_config['mode']
        user = os.environ.get('USER', os.environ.get('USERNAME', 'databricks'))

        # Start audit
        self.audit_manager.start_job(
            job_id=job_id,
            source_system=source_system,
            source_table=source_table,
            target_table=target_table,
            mode=mode,
            user=user,
            config_file=str(self.config.config_path)
        )

        start_time = datetime.now()
        source_row_count = 0
        target_row_count = 0

        try:
            self.logger.info(f"Starting ingestion [Job ID: {job_id}]")

            # Test connection
            if not self.connector.test_connection():
                raise ConnectionError("Failed to connect to source database")

            # PRE-VALIDATION: Schema check
            if self.validation_config.get('schema', {}).get('enabled', False):
                self.logger.info("Performing schema validation...")
                self.validator.validate_schema_pre_extraction(
                    source_table=source_table,
                    target_table=target_table,
                    connector=self.connector
                )

            # Extract data based on mode
            if mode == 'full':
                df = self._run_full_load()
            elif mode == 'incremental':
                df = self._run_incremental_load()
            else:
                raise ValueError(f"Unsupported ingestion mode: {mode}")

            # Check for empty result
            if df is None or df.count() == 0:
                self.logger.info("No data to ingest")
                self.audit_manager.complete_job(
                    job_id=job_id,
                    source_count=0,
                    target_count=0,
                    duration=(datetime.now() - start_time).total_seconds(),
                    validation_status='SKIPPED'
                )
                return

            # Capture source count
            source_row_count = df.count()
            self.logger.info(f"Source rows: {source_row_count}")

            # Load data to Databricks
            self._load_to_databricks(df)

            # POST-VALIDATION: Row count reconciliation
            if self.validation_config.get('row_count', {}).get('enabled', True):
                self.logger.info("Performing row count validation...")
                target_row_count = self._get_target_row_count(target_table, mode)

                self.validator.validate_row_count(
                    source_count=source_row_count,
                    target_count=target_row_count,
                    tolerance=self.validation_config.get('row_count', {}).get('tolerance', 0)
                )

                self.logger.info(f"Target rows: {target_row_count}")
                self.logger.info("Validation PASSED")

            # Complete audit
            duration = (datetime.now() - start_time).total_seconds()
            self.audit_manager.complete_job(
                job_id=job_id,
                source_count=source_row_count,
                target_count=target_row_count,
                duration=duration,
                validation_status='PASSED'
            )

            self.logger.info(f"Ingestion completed successfully [Duration: {duration:.2f}s]")

        except Exception as e:
            # Fail audit
            duration = (datetime.now() - start_time).total_seconds()
            self.audit_manager.fail_job(
                job_id=job_id,
                error_message=str(e),
                error_stacktrace=traceback.format_exc(),
                duration=duration,
                source_count=source_row_count,
                target_count=target_row_count
            )

            self.logger.error(f"Ingestion failed: {str(e)}")
            raise

    def _run_full_load(self) -> DataFrame:
        """
        Execute full load ingestion

        Returns:
            DataFrame with source data
        """
        self.logger.info("Running full load")

        ingestion_config = self.config.get_ingestion_config()
        partition_config = self.config.get_partition_config()

        # Check if custom query or table
        source_query = ingestion_config.get('query')
        source_table = ingestion_config.get('source_table')

        if source_query:
            df = self.connector.read_query(source_query, partition_config)
        elif source_table:
            df = self.connector.read_table(source_table, partition_config)
        else:
            raise ValueError("Either 'query' or 'source_table' must be specified")

        self.logger.info(f"Extracted {df.count()} rows from source")
        return df

    def _run_incremental_load(self) -> DataFrame:
        """
        Execute incremental load ingestion

        Returns:
            DataFrame with incremental data
        """
        self.logger.info("Running incremental load")

        ingestion_config = self.config.get_ingestion_config()
        source_table = ingestion_config.get('source_table')

        if not source_table:
            raise ValueError("Incremental mode requires 'source_table' to be specified")

        watermark_column = ingestion_config['watermark_column']
        partition_config = self.config.get_partition_config()

        # Get source system identifier
        source_config = self.config.get_source_config()
        source_system = source_config.get('name', source_config['type'])

        # Get last watermark value
        last_watermark = self.watermark_manager.get_watermark(
            source_system,
            source_table,
            watermark_column
        )

        # Read incremental data
        df = self.connector.read_incremental(
            source_table,
            watermark_column,
            last_watermark,
            partition_config
        )

        row_count = df.count()
        self.logger.info(f"Extracted {row_count} incremental rows from source")

        # Update watermark if data was found
        if row_count > 0:
            new_watermark = df.agg({watermark_column: "max"}).collect()[0][0]
            self.watermark_manager.update_watermark(
                source_system,
                source_table,
                watermark_column,
                new_watermark
            )

        return df

    def _load_to_databricks(self, df: DataFrame):
        """
        Load data to Databricks Delta table

        Args:
            df: DataFrame to load
        """
        target_config = self.config.get_target_config()
        target_table = f"{target_config['catalog']}.{target_config['schema']}.{target_config['table']}"

        self.logger.info(f"Loading data to {target_table}")

        # Apply column mapping if specified
        column_mapping = target_config.get('column_mapping', {})
        if column_mapping:
            df = self.schema_handler.apply_column_mapping(df, column_mapping)

        # Validate schema compatibility
        self.schema_handler.validate_schema_compatibility(df.schema, target_table)

        # Get write options
        ingestion_config = self.config.get_ingestion_config()
        mode = ingestion_config['mode']

        # Configure writer
        writer = df.write.format("delta")

        # Set write mode
        if mode == 'full':
            write_mode = target_config.get('write_mode', 'overwrite')
        else:  # incremental
            write_mode = 'append'

        writer = writer.mode(write_mode)

        # Enable schema evolution if configured
        if self.schema_handler.get_merge_schema_option():
            writer = writer.option("mergeSchema", "true")

        if self.schema_handler.get_overwrite_schema_option():
            writer = writer.option("overwriteSchema", "true")

        # Add partition columns if specified
        partition_columns = target_config.get('partition_by', [])
        if partition_columns:
            writer = writer.partitionBy(*partition_columns)

        # Write data
        writer.saveAsTable(target_table)

        self.logger.info(f"Successfully loaded data to {target_table}")

        # Optimize table if configured
        if target_config.get('optimize', False):
            self._optimize_table(target_table)

    def _optimize_table(self, table: str):
        """
        Optimize Delta table

        Args:
            table: Fully qualified table name
        """
        try:
            self.logger.info(f"Optimizing table {table}")
            self.spark.sql(f"OPTIMIZE {table}")

            # Run VACUUM if configured
            target_config = self.config.get_target_config()
            vacuum_hours = target_config.get('vacuum_hours')
            if vacuum_hours:
                self.spark.sql(f"VACUUM {table} RETAIN {vacuum_hours} HOURS")
                self.logger.info(f"Vacuumed table {table}")

        except Exception as e:
            self.logger.warning(f"Failed to optimize table: {str(e)}")

    def _get_target_row_count(self, target_table: str, mode: str) -> int:
        """
        Get row count from target table for reconciliation

        Args:
            target_table: Fully qualified target table name
            mode: Ingestion mode ('full' or 'incremental') - reserved for future use

        Returns:
            Row count in target table
        """
        try:
            # For both full and incremental, count total rows in target
            # Future enhancement: for incremental, could track only new rows
            count_df = self.spark.sql(f"SELECT COUNT(*) as cnt FROM {target_table}")
            return count_df.collect()[0]['cnt']
        except Exception as e:
            self.logger.warning(f"Could not get target count: {str(e)}")
            return 0

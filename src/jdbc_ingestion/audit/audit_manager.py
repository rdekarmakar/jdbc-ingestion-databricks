"""Audit Manager for tracking job execution lifecycle"""

from pyspark.sql import SparkSession
from typing import Any, Optional
from datetime import datetime
import logging


class AuditManager:
    """Manages audit logging for ingestion jobs"""

    def __init__(self, spark: SparkSession, catalog: str, schema: str):
        """
        Initialize audit manager

        Args:
            spark: SparkSession instance
            catalog: Databricks catalog name
            schema: Databricks schema name
        """
        self.spark = spark
        self.catalog = catalog
        self.schema = schema
        self.audit_table = f"{catalog}.{schema}._job_audit"
        self.logger = logging.getLogger(__name__)
        self._ensure_audit_table()

    def _ensure_audit_table(self):
        """Create audit table if it doesn't exist"""
        create_sql = f"""
        CREATE TABLE IF NOT EXISTS {self.audit_table} (
            job_id STRING NOT NULL,
            job_name STRING,
            source_system STRING NOT NULL,
            source_table STRING NOT NULL,
            target_table STRING NOT NULL,
            ingestion_mode STRING NOT NULL,
            execution_user STRING,

            start_time TIMESTAMP NOT NULL,
            end_time TIMESTAMP,
            duration_seconds DOUBLE,
            status STRING NOT NULL,

            source_row_count BIGINT,
            target_row_count BIGINT,
            rows_inserted BIGINT,
            rows_updated BIGINT,

            validation_status STRING,
            validation_errors STRING,

            error_message STRING,
            error_stacktrace STRING,

            config_file STRING,
            watermark_value STRING,
            created_timestamp TIMESTAMP DEFAULT CURRENT_TIMESTAMP()
        ) USING DELTA
        TBLPROPERTIES (
            'delta.enableChangeDataFeed' = 'true'
        )
        """

        try:
            self.spark.sql(create_sql)
            self.logger.info(f"Audit table ensured: {self.audit_table}")
        except Exception as e:
            self.logger.warning(f"Could not create audit table: {str(e)}")

    def start_job(
        self,
        job_id: str,
        source_system: str,
        source_table: str,
        target_table: str,
        mode: str,
        user: str,
        config_file: str = None,
        job_name: str = None
    ):
        """
        Log job start

        Args:
            job_id: Unique job identifier
            source_system: Source system name
            source_table: Source table name
            target_table: Target table name (fully qualified)
            mode: Ingestion mode ('full' or 'incremental')
            user: User who triggered the job
            config_file: Path to configuration file
            job_name: Optional job name
        """
        try:
            insert_sql = f"""
            INSERT INTO {self.audit_table}
            (job_id, job_name, source_system, source_table, target_table,
             ingestion_mode, execution_user, start_time, status, config_file)
            VALUES (
                '{job_id}',
                {f"'{job_name}'" if job_name else 'NULL'},
                '{source_system}',
                '{source_table}',
                '{target_table}',
                '{mode}',
                '{user}',
                current_timestamp(),
                'RUNNING',
                {f"'{config_file}'" if config_file else 'NULL'}
            )
            """

            self.spark.sql(insert_sql)
            self.logger.info(f"Audit log started: {job_id}")
        except Exception as e:
            self.logger.error(f"Error starting audit log: {str(e)}")

    def complete_job(
        self,
        job_id: str,
        source_count: int,
        target_count: int,
        duration: float,
        validation_status: str = 'PASSED',
        rows_inserted: int = None,
        watermark_value: str = None
    ):
        """
        Log job completion with success

        Args:
            job_id: Unique job identifier
            source_count: Number of rows extracted from source
            target_count: Number of rows in target after load
            duration: Job duration in seconds
            validation_status: Validation result ('PASSED', 'FAILED', 'SKIPPED')
            rows_inserted: Number of rows inserted (optional)
            watermark_value: Final watermark value (optional)
        """
        try:
            update_sql = f"""
            UPDATE {self.audit_table}
            SET
                status = 'SUCCESS',
                end_time = current_timestamp(),
                duration_seconds = {duration},
                source_row_count = {source_count},
                target_row_count = {target_count},
                validation_status = '{validation_status}',
                rows_inserted = {rows_inserted if rows_inserted else source_count},
                watermark_value = {f"'{watermark_value}'" if watermark_value else 'NULL'}
            WHERE job_id = '{job_id}'
            """

            self.spark.sql(update_sql)
            self.logger.info(f"Audit log completed: {job_id}")
        except Exception as e:
            self.logger.error(f"Error completing audit log: {str(e)}")

    def fail_job(
        self,
        job_id: str,
        error_message: str,
        error_stacktrace: str = None,
        duration: float = 0,
        source_count: int = 0,
        target_count: int = 0
    ):
        """
        Log job failure

        Args:
            job_id: Unique job identifier
            error_message: Error message
            error_stacktrace: Full error stack trace (optional)
            duration: Job duration before failure
            source_count: Rows extracted before failure
            target_count: Rows loaded before failure
        """
        try:
            # Escape single quotes in error messages
            error_message = error_message.replace("'", "''")
            if error_stacktrace:
                error_stacktrace = error_stacktrace.replace("'", "''")

            update_sql = f"""
            UPDATE {self.audit_table}
            SET
                status = 'FAILED',
                end_time = current_timestamp(),
                duration_seconds = {duration},
                source_row_count = {source_count},
                target_row_count = {target_count},
                validation_status = 'FAILED',
                error_message = '{error_message}',
                error_stacktrace = {f"'{error_stacktrace}'" if error_stacktrace else 'NULL'}
            WHERE job_id = '{job_id}'
            """

            self.spark.sql(update_sql)
            self.logger.info(f"Audit log failed: {job_id}")
        except Exception as e:
            self.logger.error(f"Error logging failure: {str(e)}")

    def get_job_history(self, source_table: str = None, limit: int = 10):
        """
        Query job history

        Args:
            source_table: Optional filter by source table
            limit: Number of records to return

        Returns:
            DataFrame with job history
        """
        try:
            query = f"""
            SELECT * FROM {self.audit_table}
            """
            if source_table:
                query += f" WHERE source_table = '{source_table}'"

            query += f" ORDER BY start_time DESC LIMIT {limit}"

            return self.spark.sql(query)
        except Exception as e:
            self.logger.error(f"Error querying job history: {str(e)}")
            return None

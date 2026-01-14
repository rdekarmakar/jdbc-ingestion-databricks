"""Audit Manager for tracking job execution lifecycle"""

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, lit, current_timestamp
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
            self.logger.error(f"Could not create audit table: {str(e)}")
            raise RuntimeError(f"Failed to create audit table {self.audit_table}") from e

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
            from pyspark.sql import Row

            # Create a single row DataFrame with the audit record
            audit_record = Row(
                job_id=job_id,
                job_name=job_name,
                source_system=source_system,
                source_table=source_table,
                target_table=target_table,
                ingestion_mode=mode,
                execution_user=user,
                start_time=None,  # Will use current_timestamp in SQL
                status='RUNNING',
                config_file=config_file,
                end_time=None,
                duration_seconds=None,
                source_row_count=None,
                target_row_count=None,
                rows_inserted=None,
                rows_updated=None,
                validation_status=None,
                validation_errors=None,
                error_message=None,
                error_stacktrace=None,
                watermark_value=None,
                created_timestamp=None
            )

            df = self.spark.createDataFrame([audit_record])
            df = df.withColumn("start_time", current_timestamp())

            # Select only the columns we're inserting
            df = df.select(
                'job_id', 'job_name', 'source_system', 'source_table', 'target_table',
                'ingestion_mode', 'execution_user', 'start_time', 'status', 'config_file'
            )

            df.write.format("delta").mode("append").saveAsTable(self.audit_table)
            self.logger.info(f"Audit log started: {job_id}")
        except Exception as e:
            self.logger.error(f"Error starting audit log: {str(e)}")
            raise RuntimeError(f"Failed to start audit log for job {job_id}") from e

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
            # Read the audit table
            audit_df = self.spark.table(self.audit_table)

            # Update the record using Delta merge
            from delta.tables import DeltaTable

            delta_table = DeltaTable.forName(self.spark, self.audit_table)

            # Create update DataFrame
            from pyspark.sql import Row
            update_data = Row(
                job_id=job_id,
                status='SUCCESS',
                end_time=None,  # Will use current_timestamp
                duration_seconds=duration,
                source_row_count=source_count,
                target_row_count=target_count,
                validation_status=validation_status,
                rows_inserted=rows_inserted if rows_inserted is not None else source_count,
                watermark_value=watermark_value
            )

            update_df = self.spark.createDataFrame([update_data])
            update_df = update_df.withColumn("end_time", current_timestamp())

            # Perform the merge/update
            delta_table.alias("target").merge(
                update_df.alias("source"),
                "target.job_id = source.job_id"
            ).whenMatchedUpdate(set={
                "status": "source.status",
                "end_time": "source.end_time",
                "duration_seconds": "source.duration_seconds",
                "source_row_count": "source.source_row_count",
                "target_row_count": "source.target_row_count",
                "validation_status": "source.validation_status",
                "rows_inserted": "source.rows_inserted",
                "watermark_value": "source.watermark_value"
            }).execute()

            self.logger.info(f"Audit log completed: {job_id}")
        except Exception as e:
            self.logger.error(f"Error completing audit log: {str(e)}")
            raise RuntimeError(f"Failed to complete audit log for job {job_id}") from e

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
            from delta.tables import DeltaTable
            from pyspark.sql import Row

            delta_table = DeltaTable.forName(self.spark, self.audit_table)

            # Create update DataFrame - no need to escape quotes with DataFrame API
            update_data = Row(
                job_id=job_id,
                status='FAILED',
                end_time=None,  # Will use current_timestamp
                duration_seconds=duration,
                source_row_count=source_count,
                target_row_count=target_count,
                validation_status='FAILED',
                error_message=error_message,  # Safe - no SQL injection
                error_stacktrace=error_stacktrace
            )

            update_df = self.spark.createDataFrame([update_data])
            update_df = update_df.withColumn("end_time", current_timestamp())

            # Perform the merge/update
            delta_table.alias("target").merge(
                update_df.alias("source"),
                "target.job_id = source.job_id"
            ).whenMatchedUpdate(set={
                "status": "source.status",
                "end_time": "source.end_time",
                "duration_seconds": "source.duration_seconds",
                "source_row_count": "source.source_row_count",
                "target_row_count": "source.target_row_count",
                "validation_status": "source.validation_status",
                "error_message": "source.error_message",
                "error_stacktrace": "source.error_stacktrace"
            }).execute()

            self.logger.info(f"Audit log failed: {job_id}")
        except Exception as e:
            self.logger.error(f"Error logging failure: {str(e)}")
            raise RuntimeError(f"Failed to log failure for job {job_id}") from e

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
            # Use DataFrame API instead of SQL string interpolation
            df = self.spark.table(self.audit_table)

            if source_table:
                df = df.filter(col("source_table") == lit(source_table))

            df = df.orderBy(col("start_time").desc()).limit(limit)

            return df
        except Exception as e:
            self.logger.error(f"Error querying job history: {str(e)}")
            raise RuntimeError(f"Failed to query job history from {self.audit_table}") from e

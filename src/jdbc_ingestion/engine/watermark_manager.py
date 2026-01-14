"""Watermark Manager for tracking incremental loads"""

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, lit, current_timestamp
from typing import Any, Optional
import logging


class WatermarkManager:
    """Manages watermark values for incremental ingestion"""

    def __init__(self, spark: SparkSession, catalog: str, schema: str):
        """
        Initialize watermark manager

        Args:
            spark: SparkSession instance
            catalog: Databricks catalog name
            schema: Databricks schema name
        """
        self.spark = spark
        self.catalog = catalog
        self.schema = schema
        self.watermark_table = f"{catalog}.{schema}._watermarks"
        self.logger = logging.getLogger(__name__)
        self._ensure_watermark_table()

    def _ensure_watermark_table(self):
        """Create watermark tracking table if it doesn't exist"""
        create_table_sql = f"""
        CREATE TABLE IF NOT EXISTS {self.watermark_table} (
            source_system STRING,
            source_table STRING,
            watermark_column STRING,
            watermark_value STRING,
            last_updated_timestamp TIMESTAMP,
            PRIMARY KEY (source_system, source_table, watermark_column)
        ) USING DELTA
        """
        try:
            self.spark.sql(create_table_sql)
            self.logger.info(f"Watermark table ensured: {self.watermark_table}")
        except Exception as e:
            self.logger.error(f"Could not create watermark table: {str(e)}")
            raise RuntimeError(f"Failed to create watermark table {self.watermark_table}") from e

    def get_watermark(
        self,
        source_system: str,
        source_table: str,
        watermark_column: str
    ) -> Optional[Any]:
        """
        Get the last watermark value for a source table

        Args:
            source_system: Source system identifier (e.g., 'mysql_prod')
            source_table: Source table name
            watermark_column: Watermark column name

        Returns:
            Last watermark value or None if not found
        """
        try:
            # Use DataFrame API instead of SQL string interpolation
            df = self.spark.table(self.watermark_table)

            result_df = df.filter(
                (col("source_system") == lit(source_system)) &
                (col("source_table") == lit(source_table)) &
                (col("watermark_column") == lit(watermark_column))
            ).select("watermark_value")

            result = result_df.collect()

            if result and len(result) > 0:
                watermark_value = result[0]['watermark_value']
                self.logger.info(
                    f"Retrieved watermark for {source_system}.{source_table}.{watermark_column}: {watermark_value}"
                )
                return watermark_value
            else:
                self.logger.info(
                    f"No watermark found for {source_system}.{source_table}.{watermark_column}"
                )
                return None
        except Exception as e:
            self.logger.error(f"Error retrieving watermark: {str(e)}")
            raise RuntimeError(
                f"Failed to retrieve watermark for {source_system}.{source_table}.{watermark_column}"
            ) from e

    def update_watermark(
        self,
        source_system: str,
        source_table: str,
        watermark_column: str,
        watermark_value: Any
    ):
        """
        Update the watermark value for a source table

        Args:
            source_system: Source system identifier
            source_table: Source table name
            watermark_column: Watermark column name
            watermark_value: New watermark value
        """
        try:
            from delta.tables import DeltaTable
            from pyspark.sql import Row

            # Convert watermark value to string for storage
            watermark_str = str(watermark_value) if watermark_value is not None else None

            # Create source DataFrame using safe DataFrame API
            source_data = Row(
                source_system=source_system,
                source_table=source_table,
                watermark_column=watermark_column,
                watermark_value=watermark_str,
                last_updated_timestamp=None  # Will use current_timestamp
            )

            source_df = self.spark.createDataFrame([source_data])
            source_df = source_df.withColumn("last_updated_timestamp", current_timestamp())

            # Perform merge using DataFrame API
            delta_table = DeltaTable.forName(self.spark, self.watermark_table)

            delta_table.alias("target").merge(
                source_df.alias("source"),
                """target.source_system = source.source_system AND
                   target.source_table = source.source_table AND
                   target.watermark_column = source.watermark_column"""
            ).whenMatchedUpdate(set={
                "watermark_value": "source.watermark_value",
                "last_updated_timestamp": "source.last_updated_timestamp"
            }).whenNotMatchedInsert(values={
                "source_system": "source.source_system",
                "source_table": "source.source_table",
                "watermark_column": "source.watermark_column",
                "watermark_value": "source.watermark_value",
                "last_updated_timestamp": "source.last_updated_timestamp"
            }).execute()

            self.logger.info(
                f"Updated watermark for {source_system}.{source_table}.{watermark_column} to {watermark_value}"
            )
        except Exception as e:
            self.logger.error(f"Error updating watermark: {str(e)}")
            raise

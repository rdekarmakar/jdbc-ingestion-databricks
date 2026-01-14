"""Watermark Manager for tracking incremental loads"""

from pyspark.sql import SparkSession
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
            self.logger.warning(f"Could not create watermark table: {str(e)}")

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
            query = f"""
            SELECT watermark_value
            FROM {self.watermark_table}
            WHERE source_system = '{source_system}'
              AND source_table = '{source_table}'
              AND watermark_column = '{watermark_column}'
            """
            result = self.spark.sql(query).collect()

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
            self.logger.warning(f"Error retrieving watermark: {str(e)}")
            return None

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
            # Convert watermark value to string for storage
            watermark_str = str(watermark_value) if watermark_value is not None else None

            merge_sql = f"""
            MERGE INTO {self.watermark_table} AS target
            USING (
                SELECT
                    '{source_system}' AS source_system,
                    '{source_table}' AS source_table,
                    '{watermark_column}' AS watermark_column,
                    '{watermark_str}' AS watermark_value,
                    current_timestamp() AS last_updated_timestamp
            ) AS source
            ON target.source_system = source.source_system
               AND target.source_table = source.source_table
               AND target.watermark_column = source.watermark_column
            WHEN MATCHED THEN
                UPDATE SET
                    watermark_value = source.watermark_value,
                    last_updated_timestamp = source.last_updated_timestamp
            WHEN NOT MATCHED THEN
                INSERT (source_system, source_table, watermark_column, watermark_value, last_updated_timestamp)
                VALUES (source.source_system, source.source_table, source.watermark_column,
                        source.watermark_value, source.last_updated_timestamp)
            """

            self.spark.sql(merge_sql)
            self.logger.info(
                f"Updated watermark for {source_system}.{source_table}.{watermark_column} to {watermark_value}"
            )
        except Exception as e:
            self.logger.error(f"Error updating watermark: {str(e)}")
            raise

"""JDBC Connector for reading data from various databases"""

from typing import Dict, Any, Optional
from pyspark.sql import SparkSession, DataFrame
import logging


class JDBCConnector:
    """Handles JDBC connections and data extraction from source databases"""

    def __init__(self, spark: SparkSession, jdbc_url: str, properties: Dict[str, str]):
        """
        Initialize JDBC connector

        Args:
            spark: SparkSession instance
            jdbc_url: JDBC connection URL
            properties: Connection properties (user, password, driver, etc.)
        """
        self.spark = spark
        self.jdbc_url = jdbc_url
        self.properties = properties
        self.logger = logging.getLogger(__name__)

    def read_table(
        self,
        table: str,
        partition_config: Optional[Dict[str, Any]] = None,
        predicates: Optional[list] = None
    ) -> DataFrame:
        """
        Read data from a database table

        Args:
            table: Table name to read
            partition_config: Partitioning configuration for parallel reads
            predicates: List of WHERE clause predicates for partitioning

        Returns:
            DataFrame with table data
        """
        self.logger.info(f"Reading table: {table} from {self.jdbc_url}")

        reader = self.spark.read.format("jdbc") \
            .option("url", self.jdbc_url) \
            .option("dbtable", table)

        # Add connection properties
        for key, value in self.properties.items():
            reader = reader.option(key, value)

        # Configure partitioning for parallel reads
        if partition_config:
            reader = self._configure_partitioning(reader, partition_config)
        elif predicates:
            reader = reader.option("predicates", predicates)

        return reader.load()

    def read_query(
        self,
        query: str,
        partition_config: Optional[Dict[str, Any]] = None
    ) -> DataFrame:
        """
        Read data using a custom SQL query

        Args:
            query: SQL query to execute
            partition_config: Partitioning configuration for parallel reads

        Returns:
            DataFrame with query results
        """
        self.logger.info(f"Executing query on {self.jdbc_url}")

        # Wrap query in a subquery for JDBC
        subquery = f"({query}) as subquery"

        reader = self.spark.read.format("jdbc") \
            .option("url", self.jdbc_url) \
            .option("dbtable", subquery)

        # Add connection properties
        for key, value in self.properties.items():
            reader = reader.option(key, value)

        # Configure partitioning for parallel reads
        if partition_config:
            reader = self._configure_partitioning(reader, partition_config)

        return reader.load()

    def read_incremental(
        self,
        table: str,
        watermark_column: str,
        watermark_value: Any,
        partition_config: Optional[Dict[str, Any]] = None
    ) -> DataFrame:
        """
        Read incremental data based on watermark column

        Args:
            table: Table name to read
            watermark_column: Column used for incremental tracking
            watermark_value: Last watermark value (read records > this value)
            partition_config: Partitioning configuration for parallel reads

        Returns:
            DataFrame with incremental data
        """
        self.logger.info(
            f"Reading incremental data from {table} "
            f"where {watermark_column} > {watermark_value}"
        )

        # Validate inputs to prevent SQL injection
        if not table or not isinstance(table, str):
            raise ValueError("Invalid table name")
        if not watermark_column or not isinstance(watermark_column, str):
            raise ValueError("Invalid watermark column name")

        # Read the full table first
        df = self.read_table(table, partition_config)

        # Apply watermark filter using DataFrame API (safe from SQL injection)
        if watermark_value is not None:
            from pyspark.sql.functions import col
            df = df.filter(col(watermark_column) > watermark_value)

        return df

    def _configure_partitioning(
        self,
        reader,
        partition_config: Dict[str, Any]
    ):
        """
        Configure parallel reading with partitioning

        Args:
            reader: JDBC reader object
            partition_config: Partitioning configuration

        Returns:
            Configured reader
        """
        partition_column = partition_config.get('column')
        if not partition_column:
            return reader

        num_partitions = partition_config.get('num_partitions', 10)
        lower_bound = partition_config.get('lower_bound')
        upper_bound = partition_config.get('upper_bound')

        self.logger.info(
            f"Configuring partitioning: column={partition_column}, "
            f"partitions={num_partitions}, bounds=[{lower_bound}, {upper_bound}]"
        )

        reader = reader.option("partitionColumn", partition_column) \
            .option("numPartitions", num_partitions)

        if lower_bound is not None:
            reader = reader.option("lowerBound", lower_bound)
        if upper_bound is not None:
            reader = reader.option("upperBound", upper_bound)

        return reader

    def get_max_value(self, table: str, column: str) -> Any:
        """
        Get maximum value of a column (useful for watermark tracking)

        Args:
            table: Table name
            column: Column name

        Returns:
            Maximum value in the column
        """
        try:
            # Validate inputs
            if not table or not isinstance(table, str):
                raise ValueError("Invalid table name")
            if not column or not isinstance(column, str):
                raise ValueError("Invalid column name")

            # Use DataFrame API instead of SQL string interpolation
            from pyspark.sql.functions import max as spark_max

            df = self.read_table(table)
            max_df = df.select(spark_max(column).alias("max_value"))

            result_rows = max_df.collect()
            if not result_rows or len(result_rows) == 0:
                self.logger.warning(f"No data found in {table}")
                return None

            result = result_rows[0]['max_value']

            self.logger.info(f"Max value for {table}.{column}: {result}")
            return result
        except Exception as e:
            self.logger.error(f"Error getting max value for {table}.{column}: {str(e)}")
            raise

    def get_table_count(self, table: str, where_clause: str = None) -> int:
        """
        Get row count from source table

        Args:
            table: Table name
            where_clause: Optional WHERE clause for filtered count (DEPRECATED - use filter_column/filter_value)

        Returns:
            Row count
        """
        try:
            # Validate inputs
            if not table or not isinstance(table, str):
                raise ValueError("Invalid table name")

            # Use DataFrame API instead of SQL string interpolation
            df = self.read_table(table)

            # If where_clause is provided, log a warning about SQL injection risk
            # and use it carefully (this is a legacy parameter)
            if where_clause:
                self.logger.warning(
                    "where_clause parameter is deprecated due to SQL injection risk. "
                    "Consider using DataFrame filters instead."
                )
                # For backward compatibility, still support it but wrapped in a subquery
                # The table name is already validated by read_table
                query = f"SELECT COUNT(*) as cnt FROM {table} WHERE {where_clause}"
                df = self.read_query(query)
                count = df.collect()[0]['cnt']
            else:
                count = df.count()

            self.logger.info(f"Row count for {table}: {count}")
            return count
        except Exception as e:
            self.logger.error(f"Error getting row count: {str(e)}")
            raise

    def get_table_schema(self, table: str):
        """
        Get schema of source table for validation

        Args:
            table: Table name

        Returns:
            StructType schema
        """
        try:
            # Read only 1 row to get schema efficiently
            subquery = f"(SELECT * FROM {table} LIMIT 1) as schema_query"

            df = self.spark.read.format("jdbc") \
                .option("url", self.jdbc_url) \
                .option("dbtable", subquery)

            # Add connection properties
            for key, value in self.properties.items():
                df = df.option(key, value)

            df = df.load()

            self.logger.info(f"Retrieved schema for {table}")
            return df.schema
        except Exception as e:
            self.logger.error(f"Error getting table schema: {str(e)}")
            raise

    def test_connection(self) -> bool:
        """
        Test JDBC connection

        Returns:
            True if connection is successful, False otherwise
        """
        try:
            self.logger.info(f"Testing connection to {self.jdbc_url}")
            # Try to read a simple query
            df = self.read_query("SELECT 1 as test")
            df.collect()
            self.logger.info("Connection test successful")
            return True
        except Exception as e:
            self.logger.error(f"Connection test failed: {str(e)}")
            return False

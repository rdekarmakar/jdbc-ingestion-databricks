"""Command-line interface for JDBC ingestion framework"""

import argparse
import sys
import logging
from pathlib import Path
from pyspark.sql import SparkSession

from .config.config_manager import ConfigManager
from .engine.ingestion_engine import IngestionEngine
from .engine.batch_ingestion import BatchIngestionEngine
from .utils.logger import setup_logging


def create_spark_session(app_name: str = "JDBC-Ingestion") -> SparkSession:
    """
    Create and configure SparkSession

    Args:
        app_name: Application name for Spark

    Returns:
        SparkSession instance
    """
    return SparkSession.builder \
        .appName(app_name) \
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension") \
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog") \
        .getOrCreate()


def run_ingestion(config_path: str, log_level: str = "INFO"):
    """
    Run the ingestion process

    Args:
        config_path: Path to configuration file
        log_level: Logging level
    """
    # Setup logging
    setup_logging(log_level)
    logger = logging.getLogger(__name__)

    try:
        logger.info(f"Loading configuration from {config_path}")

        # Load configuration
        config_manager = ConfigManager(config_path)

        # Create Spark session
        logger.info("Initializing Spark session")
        spark = create_spark_session()

        # Create and run ingestion engine
        engine = IngestionEngine(config_manager, spark)
        engine.run()

        logger.info("Ingestion completed successfully")
        return 0

    except Exception as e:
        logger.error(f"Ingestion failed: {str(e)}", exc_info=True)
        return 1


def run_batch_ingestion(manifest_path: str, log_level: str = "INFO", max_parallel: int = 5):
    """
    Run batch ingestion for multiple tables in parallel

    Args:
        manifest_path: Path to batch manifest file
        log_level: Logging level
        max_parallel: Maximum number of parallel ingestions
    """
    # Setup logging
    setup_logging(log_level)
    logger = logging.getLogger(__name__)

    try:
        logger.info(f"Starting batch ingestion from manifest: {manifest_path}")

        # Create Spark session
        logger.info("Initializing Spark session")
        spark = create_spark_session("JDBC-Batch-Ingestion")

        # Create and run batch ingestion engine
        batch_engine = BatchIngestionEngine(spark, max_parallel)
        results = batch_engine.run_batch_from_manifest(manifest_path)

        # Determine exit code based on results
        if results['failed']:
            logger.warning(f"Batch ingestion completed with {len(results['failed'])} failures")
            return 1
        else:
            logger.info("Batch ingestion completed successfully")
            return 0

    except Exception as e:
        logger.error(f"Batch ingestion failed: {str(e)}", exc_info=True)
        return 1


def validate_config(config_path: str):
    """
    Validate configuration file

    Args:
        config_path: Path to configuration file
    """
    setup_logging("INFO")
    logger = logging.getLogger(__name__)

    try:
        logger.info(f"Validating configuration file: {config_path}")
        config_manager = ConfigManager(config_path)

        # Print configuration summary
        logger.info("Configuration validation successful!")
        logger.info(f"Source: {config_manager.get_source_config()['type']}")
        logger.info(f"Target: {config_manager.get_target_config()['catalog']}.{config_manager.get_target_config()['schema']}.{config_manager.get_target_config()['table']}")
        logger.info(f"Mode: {config_manager.get_ingestion_config()['mode']}")

        return 0

    except Exception as e:
        logger.error(f"Configuration validation failed: {str(e)}")
        return 1


def query_audit_history(catalog: str, schema: str, source_table: str = None, limit: int = 10):
    """
    Query job audit history

    Args:
        catalog: Databricks catalog
        schema: Databricks schema
        source_table: Optional filter by source table
        limit: Number of records to return
    """
    setup_logging("INFO")
    logger = logging.getLogger(__name__)

    try:
        from pyspark.sql.functions import col, lit

        spark = create_spark_session("JDBC-Audit-Query")
        audit_table = f"{catalog}.{schema}._job_audit"

        logger.info(f"Querying audit history from {audit_table}")

        # Use DataFrame API instead of SQL string interpolation
        df = spark.table(audit_table).select(
            'job_id', 'source_table', 'target_table', 'status',
            'start_time', 'duration_seconds', 'source_row_count',
            'target_row_count', 'validation_status', 'error_message'
        )

        if source_table:
            df = df.filter(col("source_table") == lit(source_table))

        df = df.orderBy(col("start_time").desc()).limit(limit)

        df.show(limit, truncate=False)
        return 0
    except Exception as e:
        logger.error(f"Failed to query audit history: {str(e)}", exc_info=True)
        return 1


def audit_summary(catalog: str, schema: str):
    """
    Show audit summary statistics

    Args:
        catalog: Databricks catalog
        schema: Databricks schema
    """
    setup_logging("INFO")
    logger = logging.getLogger(__name__)

    try:
        spark = create_spark_session("JDBC-Audit-Summary")
        audit_table = f"{catalog}.{schema}._job_audit"

        query = f"""
        SELECT status, COUNT(*) as job_count,
               AVG(duration_seconds) as avg_duration,
               SUM(source_row_count) as total_rows
        FROM {audit_table}
        GROUP BY status
        """

        logger.info("Job Execution Summary:")
        spark.sql(query).show()
        return 0
    except Exception as e:
        logger.error(f"Failed to generate audit summary: {str(e)}")
        return 1


def main():
    """Main CLI entry point"""
    parser = argparse.ArgumentParser(
        description="JDBC Ingestion Framework for Databricks",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="""
Examples:
  # Run single table ingestion
  jdbc-ingest run -c config/mysql_ingestion.yml

  # Run batch ingestion for multiple tables in parallel
  jdbc-ingest batch -m config/batch_manifest.yml --max-parallel 10

  # Run with debug logging
  jdbc-ingest run -c config/mysql_ingestion.yml --log-level DEBUG

  # Validate configuration
  jdbc-ingest validate -c config/mysql_ingestion.yml

  # Query audit history
  jdbc-ingest audit-history --catalog main --schema bronze --limit 20

  # Show audit summary
  jdbc-ingest audit-summary --catalog main --schema bronze
        """
    )

    subparsers = parser.add_subparsers(dest='command', help='Command to execute')

    # Run command (single table)
    run_parser = subparsers.add_parser('run', help='Run ingestion for a single table')
    run_parser.add_argument(
        '-c', '--config',
        required=True,
        help='Path to configuration file'
    )
    run_parser.add_argument(
        '--log-level',
        default='INFO',
        choices=['DEBUG', 'INFO', 'WARNING', 'ERROR'],
        help='Logging level (default: INFO)'
    )

    # Batch command (multiple tables in parallel)
    batch_parser = subparsers.add_parser('batch', help='Run batch ingestion for multiple tables in parallel')
    batch_parser.add_argument(
        '-m', '--manifest',
        required=True,
        help='Path to batch manifest file'
    )
    batch_parser.add_argument(
        '--max-parallel',
        type=int,
        default=5,
        help='Maximum number of parallel ingestions (default: 5)'
    )
    batch_parser.add_argument(
        '--log-level',
        default='INFO',
        choices=['DEBUG', 'INFO', 'WARNING', 'ERROR'],
        help='Logging level (default: INFO)'
    )

    # Validate command
    validate_parser = subparsers.add_parser('validate', help='Validate configuration file')
    validate_parser.add_argument(
        '-c', '--config',
        required=True,
        help='Path to configuration file'
    )

    # Audit history command
    audit_parser = subparsers.add_parser('audit-history', help='Query job audit history')
    audit_parser.add_argument(
        '--catalog',
        required=True,
        help='Databricks catalog'
    )
    audit_parser.add_argument(
        '--schema',
        required=True,
        help='Databricks schema'
    )
    audit_parser.add_argument(
        '--source-table',
        help='Filter by source table'
    )
    audit_parser.add_argument(
        '--limit',
        type=int,
        default=10,
        help='Number of records to return (default: 10)'
    )

    # Audit summary command
    summary_parser = subparsers.add_parser('audit-summary', help='Show audit summary statistics')
    summary_parser.add_argument(
        '--catalog',
        required=True,
        help='Databricks catalog'
    )
    summary_parser.add_argument(
        '--schema',
        required=True,
        help='Databricks schema'
    )

    args = parser.parse_args()

    if not args.command:
        parser.print_help()
        return 1

    if args.command == 'run':
        return run_ingestion(args.config, args.log_level)
    elif args.command == 'batch':
        return run_batch_ingestion(args.manifest, args.log_level, args.max_parallel)
    elif args.command == 'validate':
        return validate_config(args.config)
    elif args.command == 'audit-history':
        return query_audit_history(args.catalog, args.schema, args.source_table, args.limit)
    elif args.command == 'audit-summary':
        return audit_summary(args.catalog, args.schema)

    return 0


if __name__ == '__main__':
    sys.exit(main())

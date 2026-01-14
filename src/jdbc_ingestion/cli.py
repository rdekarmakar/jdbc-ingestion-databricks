"""Command-line interface for JDBC ingestion framework"""

import argparse
import sys
import logging
from pathlib import Path
from pyspark.sql import SparkSession

from .config.config_manager import ConfigManager
from .engine.ingestion_engine import IngestionEngine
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


def main():
    """Main CLI entry point"""
    parser = argparse.ArgumentParser(
        description="JDBC Ingestion Framework for Databricks",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="""
Examples:
  # Run ingestion with a configuration file
  jdbc-ingest run -c config/mysql_ingestion.yml

  # Run with debug logging
  jdbc-ingest run -c config/mysql_ingestion.yml --log-level DEBUG

  # Validate configuration
  jdbc-ingest validate -c config/mysql_ingestion.yml
        """
    )

    subparsers = parser.add_subparsers(dest='command', help='Command to execute')

    # Run command
    run_parser = subparsers.add_parser('run', help='Run ingestion process')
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

    # Validate command
    validate_parser = subparsers.add_parser('validate', help='Validate configuration file')
    validate_parser.add_argument(
        '-c', '--config',
        required=True,
        help='Path to configuration file'
    )

    args = parser.parse_args()

    if not args.command:
        parser.print_help()
        return 1

    if args.command == 'run':
        return run_ingestion(args.config, args.log_level)
    elif args.command == 'validate':
        return validate_config(args.config)

    return 0


if __name__ == '__main__':
    sys.exit(main())

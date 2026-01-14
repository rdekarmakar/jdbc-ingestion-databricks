"""Batch Ingestion Engine for parallel table processing"""

from pyspark.sql import SparkSession
from typing import List, Dict, Any, Optional
import logging
from concurrent.futures import ThreadPoolExecutor, as_completed
from pathlib import Path

from ..config.config_manager import ConfigManager
from .ingestion_engine import IngestionEngine


class BatchIngestionEngine:
    """Orchestrates parallel ingestion of multiple tables"""

    def __init__(self, spark: SparkSession, max_parallel: int = 5):
        """
        Initialize batch ingestion engine

        Args:
            spark: SparkSession instance
            max_parallel: Maximum number of parallel ingestions (default: 5)
        """
        self.spark = spark
        self.max_parallel = max_parallel
        self.logger = logging.getLogger(__name__)

    def run_batch(self, config_files: List[str]) -> Dict[str, Any]:
        """
        Run ingestion for multiple tables in parallel

        Args:
            config_files: List of configuration file paths

        Returns:
            Dictionary with results for each table
        """
        self.logger.info(f"Starting batch ingestion for {len(config_files)} tables")
        self.logger.info(f"Max parallel ingestions: {self.max_parallel}")

        results = {
            'successful': [],
            'failed': [],
            'total': len(config_files)
        }

        with ThreadPoolExecutor(max_workers=self.max_parallel) as executor:
            # Submit all ingestion jobs
            future_to_config = {
                executor.submit(self._run_single_ingestion, config_file): config_file
                for config_file in config_files
            }

            # Process completed jobs
            for future in as_completed(future_to_config):
                config_file = future_to_config[future]
                try:
                    result = future.result()
                    results['successful'].append({
                        'config': config_file,
                        'status': 'success',
                        'message': result
                    })
                    self.logger.info(f"✓ Successfully completed: {config_file}")
                except Exception as e:
                    results['failed'].append({
                        'config': config_file,
                        'status': 'failed',
                        'error': str(e)
                    })
                    self.logger.error(f"✗ Failed: {config_file} - {str(e)}")

        # Print summary
        self._print_summary(results)

        return results

    def run_batch_from_manifest(self, manifest_path: str) -> Dict[str, Any]:
        """
        Run batch ingestion from a manifest file

        Args:
            manifest_path: Path to manifest YAML file containing list of configs

        Returns:
            Dictionary with results for each table
        """
        import yaml

        self.logger.info(f"Loading manifest from: {manifest_path}")

        with open(manifest_path, 'r') as f:
            manifest = yaml.safe_load(f)

        # Extract configuration files from manifest
        config_files = manifest.get('ingestion_configs', [])

        if not config_files:
            raise ValueError("Manifest file must contain 'ingestion_configs' list")

        # Override max_parallel if specified in manifest
        max_parallel = manifest.get('max_parallel', self.max_parallel)
        self.max_parallel = max_parallel

        return self.run_batch(config_files)

    def _run_single_ingestion(self, config_file: str) -> str:
        """
        Run ingestion for a single table

        Args:
            config_file: Path to configuration file

        Returns:
            Success message
        """
        try:
            self.logger.info(f"Starting ingestion: {config_file}")

            # Load configuration
            config_manager = ConfigManager(config_file)

            # Get target table for logging
            target_config = config_manager.get_target_config()
            table_name = f"{target_config['catalog']}.{target_config['schema']}.{target_config['table']}"

            # Create and run ingestion engine
            engine = IngestionEngine(config_manager, self.spark)
            engine.run()

            return f"Ingested {table_name}"

        except Exception as e:
            self.logger.error(f"Error in {config_file}: {str(e)}", exc_info=True)
            raise

    def _print_summary(self, results: Dict[str, Any]):
        """
        Print summary of batch ingestion

        Args:
            results: Results dictionary
        """
        total = results['total']
        successful = len(results['successful'])
        failed = len(results['failed'])

        self.logger.info("=" * 60)
        self.logger.info("BATCH INGESTION SUMMARY")
        self.logger.info("=" * 60)
        self.logger.info(f"Total tables: {total}")
        self.logger.info(f"Successful: {successful}")
        self.logger.info(f"Failed: {failed}")
        self.logger.info("=" * 60)

        if results['failed']:
            self.logger.error("Failed ingestions:")
            for failure in results['failed']:
                self.logger.error(f"  - {failure['config']}: {failure['error']}")

"""Configuration Manager for JDBC Ingestion Framework"""

import yaml
import os
from typing import Dict, Any, List, Optional
from pathlib import Path


class ConfigManager:
    """Manages configuration loading and validation for JDBC ingestion"""

    def __init__(self, config_path: str):
        """
        Initialize configuration manager

        Args:
            config_path: Path to YAML configuration file
        """
        self.config_path = Path(config_path)
        self.config = self._load_config()
        self._validate_config()

    def _load_config(self) -> Dict[str, Any]:
        """Load configuration from YAML file"""
        if not self.config_path.exists():
            raise FileNotFoundError(f"Configuration file not found: {self.config_path}")

        with open(self.config_path, 'r') as f:
            config = yaml.safe_load(f)

        # Load environment variables if specified
        if 'env_file' in config:
            from dotenv import load_dotenv
            env_path = Path(config['env_file'])
            if env_path.exists():
                load_dotenv(env_path)

        return config

    def _validate_config(self):
        """Validate required configuration fields"""
        required_fields = ['source', 'target', 'ingestion']
        for field in required_fields:
            if field not in self.config:
                raise ValueError(f"Missing required configuration field: {field}")

        # Validate source configuration
        source = self.config['source']
        required_source_fields = ['type', 'connection']
        for field in required_source_fields:
            if field not in source:
                raise ValueError(f"Missing required source field: {field}")

        # Validate target configuration
        target = self.config['target']
        required_target_fields = ['catalog', 'schema', 'table']
        for field in required_target_fields:
            if field not in target:
                raise ValueError(f"Missing required target field: {field}")

        # Validate ingestion configuration
        ingestion = self.config['ingestion']
        if 'mode' not in ingestion:
            raise ValueError("Missing required ingestion field: mode")

        if ingestion['mode'] not in ['full', 'incremental']:
            raise ValueError(f"Invalid ingestion mode: {ingestion['mode']}. Must be 'full' or 'incremental'")

        if ingestion['mode'] == 'incremental' and 'watermark_column' not in ingestion:
            raise ValueError("Incremental mode requires 'watermark_column' to be specified")

    def get_source_config(self) -> Dict[str, Any]:
        """Get source database configuration"""
        return self.config['source']

    def get_target_config(self) -> Dict[str, Any]:
        """Get target Databricks configuration"""
        return self.config['target']

    def get_ingestion_config(self) -> Dict[str, Any]:
        """Get ingestion configuration"""
        return self.config['ingestion']

    def get_jdbc_url(self) -> str:
        """Build JDBC URL from source configuration"""
        source = self.config['source']
        connection = source['connection']

        # Replace environment variables in connection string
        jdbc_url = connection.get('jdbc_url')
        if jdbc_url:
            jdbc_url = os.path.expandvars(jdbc_url)
            return jdbc_url

        # Build JDBC URL from components
        db_type = source['type'].lower()
        host = os.path.expandvars(connection.get('host', 'localhost'))
        port = connection.get('port')
        database = os.path.expandvars(connection.get('database', ''))

        if db_type == 'mysql':
            port = port or 3306
            return f"jdbc:mysql://{host}:{port}/{database}"
        elif db_type == 'postgresql':
            port = port or 5432
            return f"jdbc:postgresql://{host}:{port}/{database}"
        elif db_type == 'sqlserver':
            port = port or 1433
            return f"jdbc:sqlserver://{host}:{port};databaseName={database}"
        elif db_type == 'oracle':
            port = port or 1521
            service_name = connection.get('service_name', database)
            return f"jdbc:oracle:thin:@{host}:{port}/{service_name}"
        else:
            raise ValueError(f"Unsupported database type: {db_type}")

    def get_jdbc_properties(self) -> Dict[str, str]:
        """Get JDBC connection properties"""
        source = self.config['source']
        connection = source['connection']

        # Handle username - support both direct value and secret scope
        username = self._resolve_credential(connection.get('username', ''))

        # Handle password - support both direct value and secret scope
        password = self._resolve_credential(connection.get('password', ''))

        properties = {
            'user': username,
            'password': password,
            'driver': self._get_driver_class(source['type'])
        }

        # Add additional properties if specified
        if 'properties' in connection:
            properties.update(connection['properties'])

        return properties

    def _get_driver_class(self, db_type: str) -> str:
        """Get JDBC driver class for database type"""
        drivers = {
            'mysql': 'com.mysql.cj.jdbc.Driver',
            'postgresql': 'org.postgresql.Driver',
            'sqlserver': 'com.microsoft.sqlserver.jdbc.SQLServerDriver',
            'oracle': 'oracle.jdbc.driver.OracleDriver'
        }

        driver = drivers.get(db_type.lower())
        if not driver:
            raise ValueError(f"Unsupported database type: {db_type}")

        return driver

    def get_source_query(self) -> Optional[str]:
        """Get source query or table name"""
        ingestion = self.config['ingestion']
        return ingestion.get('query') or ingestion.get('source_table')

    def get_partition_config(self) -> Optional[Dict[str, Any]]:
        """Get partition configuration if specified"""
        ingestion = self.config['ingestion']
        return ingestion.get('partitioning')

    def get_schema_evolution_mode(self) -> str:
        """Get schema evolution mode"""
        target = self.config['target']
        return target.get('schema_evolution', 'strict')

    def get_validation_config(self) -> Dict[str, Any]:
        """
        Get validation configuration with sensible defaults

        Returns:
            Validation configuration dictionary
        """
        default_validation = {
            'enabled': True,
            'fail_on_error': True,
            'schema': {
                'enabled': True,
                'check_columns': True,
                'check_datatypes': True,
                'required_columns': []
            },
            'row_count': {
                'enabled': True,
                'tolerance': 0,
                'tolerance_percent': 0.0
            }
        }

        # Get user validation config
        user_validation = self.config.get('validation', {})

        # If validation disabled globally, return disabled config
        if user_validation.get('enabled') is False:
            return {'enabled': False}

        # Merge with defaults
        merged = default_validation.copy()

        # Merge schema validation settings
        if 'schema' in user_validation:
            merged['schema'].update(user_validation['schema'])

        # Merge row count validation settings
        if 'row_count' in user_validation:
            merged['row_count'].update(user_validation['row_count'])

        # Override fail_on_error if specified
        merged['fail_on_error'] = user_validation.get('fail_on_error', True)

        return merged

    def _resolve_credential(self, credential_config: Any) -> str:
        """
        Resolve credential from various sources

        Args:
            credential_config: Can be a string (direct value or env var)
                              or dict with secret scope info

        Returns:
            Resolved credential value
        """
        # If it's a string, expand environment variables
        if isinstance(credential_config, str):
            return os.path.expandvars(credential_config)

        # If it's a dict, check for Databricks secret scope
        if isinstance(credential_config, dict):
            scope = credential_config.get('secret_scope')
            key = credential_config.get('secret_key')

            if scope and key:
                # Import dbutils only when needed (Databricks environment)
                try:
                    from pyspark.dbutils import DBUtils
                    from pyspark.sql import SparkSession

                    spark = SparkSession.getActiveSession()
                    if spark is None:
                        raise RuntimeError("No active Spark session found for secret resolution")

                    dbutils = DBUtils(spark)
                    return dbutils.secrets.get(scope=scope, key=key)
                except ImportError:
                    raise ImportError(
                        "Databricks secret scopes require running in Databricks environment"
                    )

            # Fallback to direct value if specified
            if 'value' in credential_config:
                return os.path.expandvars(credential_config['value'])

        return ''

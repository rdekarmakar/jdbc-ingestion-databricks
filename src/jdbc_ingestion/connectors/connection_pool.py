"""Connection pooling configuration for JDBC connections

This module provides configuration options for JDBC connection pooling
to prevent connection exhaustion and improve performance.
"""

from typing import Dict, Any, Optional
import logging


logger = logging.getLogger(__name__)


class ConnectionPoolConfig:
    """
    Configuration for JDBC connection pooling

    Connection pooling helps manage database connections efficiently by:
    - Reusing existing connections instead of creating new ones
    - Limiting the maximum number of concurrent connections
    - Managing connection timeouts
    - Validating connections before use
    """

    def __init__(
        self,
        max_pool_size: int = 10,
        min_pool_size: int = 2,
        connection_timeout_ms: int = 30000,
        idle_timeout_ms: int = 600000,
        max_lifetime_ms: int = 1800000,
        validation_timeout_ms: int = 5000
    ):
        """
        Initialize connection pool configuration

        Args:
            max_pool_size: Maximum number of connections in the pool (default: 10)
            min_pool_size: Minimum number of idle connections (default: 2)
            connection_timeout_ms: Timeout for getting a connection from pool in ms (default: 30s)
            idle_timeout_ms: Maximum time a connection can sit idle in pool in ms (default: 10min)
            max_lifetime_ms: Maximum lifetime of a connection in ms (default: 30min)
            validation_timeout_ms: Timeout for connection validation in ms (default: 5s)
        """
        self.max_pool_size = max_pool_size
        self.min_pool_size = min_pool_size
        self.connection_timeout_ms = connection_timeout_ms
        self.idle_timeout_ms = idle_timeout_ms
        self.max_lifetime_ms = max_lifetime_ms
        self.validation_timeout_ms = validation_timeout_ms

        self._validate_config()

    def _validate_config(self):
        """Validate configuration parameters"""
        if self.min_pool_size > self.max_pool_size:
            raise ValueError(
                f"min_pool_size ({self.min_pool_size}) cannot be greater than "
                f"max_pool_size ({self.max_pool_size})"
            )

        if self.min_pool_size < 0:
            raise ValueError(f"min_pool_size must be non-negative, got {self.min_pool_size}")

        if self.max_pool_size <= 0:
            raise ValueError(f"max_pool_size must be positive, got {self.max_pool_size}")

        logger.info(
            f"Connection pool configured: min={self.min_pool_size}, "
            f"max={self.max_pool_size}, timeout={self.connection_timeout_ms}ms"
        )

    def to_jdbc_properties(self) -> Dict[str, Any]:
        """
        Convert configuration to JDBC properties

        Returns:
            Dictionary of JDBC connection pool properties

        Note:
            Property names vary by JDBC driver. This provides common properties
            that work with most drivers (HikariCP, C3P0, DBCP, etc.)
        """
        properties = {
            # Connection pool size
            'maximumPoolSize': str(self.max_pool_size),
            'minimumIdle': str(self.min_pool_size),

            # Timeouts
            'connectionTimeout': str(self.connection_timeout_ms),
            'idleTimeout': str(self.idle_timeout_ms),
            'maxLifetime': str(self.max_lifetime_ms),
            'validationTimeout': str(self.validation_timeout_ms),

            # Connection testing
            'connectionTestQuery': 'SELECT 1',

            # Performance
            'cachePrepStmts': 'true',
            'prepStmtCacheSize': '250',
            'prepStmtCacheSqlLimit': '2048',
        }

        return properties

    def to_spark_jdbc_options(self) -> Dict[str, str]:
        """
        Convert configuration to Spark JDBC options

        Returns:
            Dictionary of Spark JDBC options for connection pooling

        Note:
            Spark JDBC has its own connection management. These options
            help tune performance for large-scale data ingestion.
        """
        options = {
            # Connection pool configuration (driver-specific)
            'maxPoolSize': str(self.max_pool_size),
            'minPoolSize': str(self.min_pool_size),

            # Query timeout in seconds
            'queryTimeout': str(self.connection_timeout_ms // 1000),

            # Enable connection pooling (driver-specific)
            'useConnectionPooling': 'true',
        }

        return options

    @classmethod
    def for_small_workload(cls) -> 'ConnectionPoolConfig':
        """
        Create configuration optimized for small workloads

        Suitable for:
        - Development/testing
        - Small tables (<1M rows)
        - Low concurrency (1-3 parallel jobs)

        Returns:
            ConnectionPoolConfig instance
        """
        return cls(
            max_pool_size=5,
            min_pool_size=1,
            connection_timeout_ms=10000,
            idle_timeout_ms=300000,
            max_lifetime_ms=600000
        )

    @classmethod
    def for_medium_workload(cls) -> 'ConnectionPoolConfig':
        """
        Create configuration optimized for medium workloads

        Suitable for:
        - Production environments
        - Medium tables (1M-100M rows)
        - Medium concurrency (5-10 parallel jobs)

        Returns:
            ConnectionPoolConfig instance
        """
        return cls(
            max_pool_size=10,
            min_pool_size=2,
            connection_timeout_ms=30000,
            idle_timeout_ms=600000,
            max_lifetime_ms=1800000
        )

    @classmethod
    def for_large_workload(cls) -> 'ConnectionPoolConfig':
        """
        Create configuration optimized for large workloads

        Suitable for:
        - High-scale production
        - Large tables (>100M rows)
        - High concurrency (10+ parallel jobs)

        Returns:
            ConnectionPoolConfig instance
        """
        return cls(
            max_pool_size=20,
            min_pool_size=5,
            connection_timeout_ms=60000,
            idle_timeout_ms=900000,
            max_lifetime_ms=3600000
        )

    def __str__(self) -> str:
        """String representation of configuration"""
        return (
            f"ConnectionPoolConfig(max={self.max_pool_size}, "
            f"min={self.min_pool_size}, "
            f"timeout={self.connection_timeout_ms}ms)"
        )

    def __repr__(self) -> str:
        """Detailed representation of configuration"""
        return (
            f"ConnectionPoolConfig("
            f"max_pool_size={self.max_pool_size}, "
            f"min_pool_size={self.min_pool_size}, "
            f"connection_timeout_ms={self.connection_timeout_ms}, "
            f"idle_timeout_ms={self.idle_timeout_ms}, "
            f"max_lifetime_ms={self.max_lifetime_ms}, "
            f"validation_timeout_ms={self.validation_timeout_ms})"
        )


# Pre-configured connection pool profiles
SMALL_WORKLOAD_POOL = ConnectionPoolConfig.for_small_workload()
MEDIUM_WORKLOAD_POOL = ConnectionPoolConfig.for_medium_workload()
LARGE_WORKLOAD_POOL = ConnectionPoolConfig.for_large_workload()


def get_recommended_pool_config(
    estimated_table_size: int,
    parallel_jobs: int
) -> ConnectionPoolConfig:
    """
    Get recommended connection pool configuration based on workload

    Args:
        estimated_table_size: Estimated number of rows in source table
        parallel_jobs: Number of parallel ingestion jobs

    Returns:
        Recommended ConnectionPoolConfig

    Example:
        config = get_recommended_pool_config(
            estimated_table_size=50_000_000,
            parallel_jobs=8
        )
    """
    # Determine workload size
    if estimated_table_size < 1_000_000 and parallel_jobs <= 3:
        logger.info("Using small workload connection pool configuration")
        return SMALL_WORKLOAD_POOL
    elif estimated_table_size < 100_000_000 and parallel_jobs <= 10:
        logger.info("Using medium workload connection pool configuration")
        return MEDIUM_WORKLOAD_POOL
    else:
        logger.info("Using large workload connection pool configuration")
        return LARGE_WORKLOAD_POOL

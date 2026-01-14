"""Retry utilities with exponential backoff for transient failures"""

import logging
from functools import wraps
from typing import Callable, Type, Tuple
from tenacity import (
    retry,
    stop_after_attempt,
    wait_exponential,
    retry_if_exception_type,
    before_sleep_log,
    after_log
)


logger = logging.getLogger(__name__)


# Common transient exceptions that should trigger retry
TRANSIENT_EXCEPTIONS = (
    ConnectionError,
    TimeoutError,
    OSError,
)


def retry_on_transient_error(
    max_attempts: int = 3,
    min_wait_seconds: int = 1,
    max_wait_seconds: int = 60,
    exception_types: Tuple[Type[Exception], ...] = TRANSIENT_EXCEPTIONS
):
    """
    Decorator to retry a function on transient errors with exponential backoff

    Args:
        max_attempts: Maximum number of retry attempts (default: 3)
        min_wait_seconds: Minimum wait time between retries (default: 1)
        max_wait_seconds: Maximum wait time between retries (default: 60)
        exception_types: Tuple of exception types to retry on

    Returns:
        Decorated function with retry logic

    Example:
        @retry_on_transient_error(max_attempts=5)
        def fetch_data_from_db():
            # This will retry up to 5 times on connection errors
            return db.query("SELECT * FROM table")
    """
    return retry(
        stop=stop_after_attempt(max_attempts),
        wait=wait_exponential(
            multiplier=1,
            min=min_wait_seconds,
            max=max_wait_seconds
        ),
        retry=retry_if_exception_type(exception_types),
        before_sleep=before_sleep_log(logger, logging.WARNING),
        after=after_log(logger, logging.INFO),
        reraise=True
    )


def retry_jdbc_operation(max_attempts: int = 3):
    """
    Decorator specifically for JDBC operations

    Retries on common JDBC-related transient errors:
    - Connection errors
    - Timeout errors
    - Network errors

    Args:
        max_attempts: Maximum number of retry attempts (default: 3)

    Returns:
        Decorated function with JDBC-specific retry logic

    Example:
        @retry_jdbc_operation(max_attempts=5)
        def read_from_database(connector, table):
            return connector.read_table(table)
    """
    # JDBC-specific exceptions (add more as needed)
    jdbc_exceptions = TRANSIENT_EXCEPTIONS + (
        # Add JDBC-specific exceptions here if available
        # e.g., java.sql.SQLException (if using py4j)
    )

    return retry_on_transient_error(
        max_attempts=max_attempts,
        min_wait_seconds=2,
        max_wait_seconds=120,
        exception_types=jdbc_exceptions
    )


def retry_databricks_operation(max_attempts: int = 5):
    """
    Decorator for Databricks/Delta Lake operations

    Retries on transient Databricks errors with longer backoff times
    since Databricks operations can be slower

    Args:
        max_attempts: Maximum number of retry attempts (default: 5)

    Returns:
        Decorated function with Databricks-specific retry logic

    Example:
        @retry_databricks_operation()
        def merge_into_delta_table(delta_table, updates):
            delta_table.merge(updates).execute()
    """
    return retry_on_transient_error(
        max_attempts=max_attempts,
        min_wait_seconds=5,
        max_wait_seconds=300,  # Up to 5 minutes
        exception_types=TRANSIENT_EXCEPTIONS
    )


class RetryableError(Exception):
    """
    Custom exception to explicitly mark errors as retryable

    Wrap transient errors in this exception to trigger retries
    even if they're not in the default transient exception list
    """
    pass


def with_retry(
    func: Callable = None,
    *,
    max_attempts: int = 3,
    min_wait: int = 1,
    max_wait: int = 60
):
    """
    Flexible retry decorator that can be used with or without arguments

    Args:
        func: Function to decorate (when used without parentheses)
        max_attempts: Maximum retry attempts
        min_wait: Minimum wait time in seconds
        max_wait: Maximum wait time in seconds

    Returns:
        Decorated function with retry logic

    Example:
        # Without arguments (uses defaults)
        @with_retry
        def my_function():
            pass

        # With arguments
        @with_retry(max_attempts=5, min_wait=2)
        def my_function():
            pass
    """
    def decorator(f):
        @wraps(f)
        def wrapper(*args, **kwargs):
            retry_decorator = retry_on_transient_error(
                max_attempts=max_attempts,
                min_wait_seconds=min_wait,
                max_wait_seconds=max_wait
            )
            return retry_decorator(f)(*args, **kwargs)
        return wrapper

    # Handle both @with_retry and @with_retry(...) syntax
    if func is None:
        return decorator
    else:
        return decorator(func)

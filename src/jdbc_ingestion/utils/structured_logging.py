"""Structured JSON logging for production environments"""

import logging
import json
import sys
from datetime import datetime
from typing import Any, Dict, Optional
import traceback


class StructuredLogger:
    """
    Structured logger that outputs JSON-formatted logs

    This logger is ideal for production environments where logs are
    ingested by log aggregation systems (e.g., ELK, Splunk, CloudWatch)
    """

    def __init__(
        self,
        name: str,
        level: int = logging.INFO,
        include_timestamp: bool = True,
        include_hostname: bool = False
    ):
        """
        Initialize structured logger

        Args:
            name: Logger name (typically __name__)
            level: Logging level
            include_timestamp: Include timestamp in each log entry
            include_hostname: Include hostname in each log entry
        """
        self.logger = logging.getLogger(name)
        self.logger.setLevel(level)
        self.include_timestamp = include_timestamp
        self.include_hostname = include_hostname

        # Remove existing handlers to avoid duplicates
        self.logger.handlers.clear()

        # Add JSON formatter
        handler = logging.StreamHandler(sys.stdout)
        handler.setFormatter(JSONFormatter(
            include_timestamp=include_timestamp,
            include_hostname=include_hostname
        ))
        self.logger.addHandler(handler)

    def _log(
        self,
        level: int,
        message: str,
        extra: Optional[Dict[str, Any]] = None,
        exc_info: Optional[Exception] = None
    ):
        """
        Internal method to log with structured data

        Args:
            level: Log level
            message: Log message
            extra: Additional structured data
            exc_info: Exception information
        """
        log_data = {'message': message}

        if extra:
            log_data.update(extra)

        if exc_info:
            log_data['exception'] = {
                'type': type(exc_info).__name__,
                'message': str(exc_info),
                'traceback': traceback.format_exc()
            }

        self.logger.log(level, json.dumps(log_data))

    def info(self, message: str, **kwargs):
        """Log info message with structured data"""
        self._log(logging.INFO, message, extra=kwargs)

    def warning(self, message: str, **kwargs):
        """Log warning message with structured data"""
        self._log(logging.WARNING, message, extra=kwargs)

    def error(self, message: str, exc_info: Optional[Exception] = None, **kwargs):
        """Log error message with structured data and exception info"""
        self._log(logging.ERROR, message, extra=kwargs, exc_info=exc_info)

    def debug(self, message: str, **kwargs):
        """Log debug message with structured data"""
        self._log(logging.DEBUG, message, extra=kwargs)

    def critical(self, message: str, exc_info: Optional[Exception] = None, **kwargs):
        """Log critical message with structured data"""
        self._log(logging.CRITICAL, message, extra=kwargs, exc_info=exc_info)


class JSONFormatter(logging.Formatter):
    """
    JSON formatter for Python logging

    Formats log records as JSON objects for easy parsing by log aggregation systems
    """

    def __init__(
        self,
        include_timestamp: bool = True,
        include_hostname: bool = False,
        timestamp_format: str = '%Y-%m-%dT%H:%M:%S.%fZ'
    ):
        """
        Initialize JSON formatter

        Args:
            include_timestamp: Include timestamp in output
            include_hostname: Include hostname in output
            timestamp_format: Timestamp format string
        """
        super().__init__()
        self.include_timestamp = include_timestamp
        self.include_hostname = include_hostname
        self.timestamp_format = timestamp_format

        if include_hostname:
            import socket
            self.hostname = socket.gethostname()

    def format(self, record: logging.LogRecord) -> str:
        """
        Format log record as JSON

        Args:
            record: Log record to format

        Returns:
            JSON-formatted log string
        """
        log_data = {
            'level': record.levelname,
            'logger': record.name,
            'message': record.getMessage(),
        }

        if self.include_timestamp:
            log_data['timestamp'] = datetime.utcfromtimestamp(
                record.created
            ).strftime(self.timestamp_format)

        if self.include_hostname:
            log_data['hostname'] = self.hostname

        # Add exception info if present
        if record.exc_info:
            log_data['exception'] = {
                'type': record.exc_info[0].__name__ if record.exc_info[0] else None,
                'message': str(record.exc_info[1]) if record.exc_info[1] else None,
                'traceback': self.formatException(record.exc_info) if record.exc_info else None
            }

        # Add extra fields
        if hasattr(record, 'job_id'):
            log_data['job_id'] = record.job_id
        if hasattr(record, 'source_table'):
            log_data['source_table'] = record.source_table
        if hasattr(record, 'target_table'):
            log_data['target_table'] = record.target_table
        if hasattr(record, 'duration'):
            log_data['duration'] = record.duration

        return json.dumps(log_data)


def setup_structured_logging(
    level: str = "INFO",
    use_json: bool = False,
    include_hostname: bool = False
) -> None:
    """
    Setup structured logging for the entire application

    Args:
        level: Logging level (DEBUG, INFO, WARNING, ERROR, CRITICAL)
        use_json: Use JSON formatter (recommended for production)
        include_hostname: Include hostname in logs

    Example:
        # Development: human-readable logs
        setup_structured_logging(level="DEBUG", use_json=False)

        # Production: JSON logs for log aggregation
        setup_structured_logging(level="INFO", use_json=True, include_hostname=True)
    """
    log_level = getattr(logging, level.upper())
    root_logger = logging.getLogger()
    root_logger.setLevel(log_level)

    # Remove existing handlers
    root_logger.handlers.clear()

    # Create console handler
    console_handler = logging.StreamHandler(sys.stdout)
    console_handler.setLevel(log_level)

    # Set formatter
    if use_json:
        formatter = JSONFormatter(
            include_timestamp=True,
            include_hostname=include_hostname
        )
    else:
        # Human-readable format for development
        formatter = logging.Formatter(
            '%(asctime)s - %(name)s - %(levelname)s - %(message)s',
            datefmt='%Y-%m-%d %H:%M:%S'
        )

    console_handler.setFormatter(formatter)
    root_logger.addHandler(console_handler)


class LogContext:
    """
    Context manager for adding context to logs

    Example:
        with LogContext(job_id='job_123', table='users'):
            logger.info('Processing started')
            # Logs will include job_id and table in structured format
    """

    def __init__(self, **kwargs):
        """
        Initialize log context with key-value pairs

        Args:
            **kwargs: Context key-value pairs to add to all logs
        """
        self.context = kwargs
        self.old_factory = None

    def __enter__(self):
        """Enter context - modify log record factory"""
        old_factory = logging.getLogRecordFactory()

        def record_factory(*args, **kwargs):
            record = old_factory(*args, **kwargs)
            for key, value in self.context.items():
                setattr(record, key, value)
            return record

        logging.setLogRecordFactory(record_factory)
        self.old_factory = old_factory
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        """Exit context - restore original log record factory"""
        if self.old_factory:
            logging.setLogRecordFactory(self.old_factory)

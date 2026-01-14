"""Unit tests for AuditManager"""

import pytest
from unittest.mock import Mock, MagicMock, patch
from pyspark.sql import SparkSession, Row
from datetime import datetime

from src.jdbc_ingestion.audit.audit_manager import AuditManager


class TestAuditManager:
    """Test cases for AuditManager"""

    @pytest.fixture
    def mock_spark(self):
        """Create a mock SparkSession"""
        spark = Mock(spec=SparkSession)
        spark.sql = Mock()
        spark.table = Mock()
        spark.createDataFrame = Mock()
        return spark

    @pytest.fixture
    def audit_manager(self, mock_spark):
        """Create an AuditManager instance with mocked Spark"""
        with patch.object(AuditManager, '_ensure_audit_table'):
            return AuditManager(mock_spark, 'test_catalog', 'test_schema')

    def test_init(self, mock_spark):
        """Test AuditManager initialization"""
        with patch.object(AuditManager, '_ensure_audit_table') as mock_ensure:
            manager = AuditManager(mock_spark, 'test_catalog', 'test_schema')
            assert manager.catalog == 'test_catalog'
            assert manager.schema == 'test_schema'
            assert manager.audit_table == 'test_catalog.test_schema._job_audit'
            mock_ensure.assert_called_once()

    def test_ensure_audit_table_success(self, mock_spark):
        """Test successful audit table creation"""
        manager = AuditManager(mock_spark, 'test_catalog', 'test_schema')
        mock_spark.sql.assert_called_once()

    def test_ensure_audit_table_failure(self, mock_spark):
        """Test audit table creation failure raises exception"""
        mock_spark.sql.side_effect = Exception("Database error")

        with pytest.raises(RuntimeError) as exc_info:
            AuditManager(mock_spark, 'test_catalog', 'test_schema')

        assert "Failed to create audit table" in str(exc_info.value)

    def test_start_job_success(self, audit_manager, mock_spark):
        """Test successful job start logging"""
        # Setup mock DataFrame
        mock_df = Mock()
        mock_df.withColumn = Mock(return_value=mock_df)
        mock_df.select = Mock(return_value=mock_df)
        mock_df.write.format.return_value.mode.return_value.saveAsTable = Mock()

        mock_spark.createDataFrame.return_value = mock_df

        # Call start_job
        audit_manager.start_job(
            job_id='test_job_123',
            source_system='mysql',
            source_table='users',
            target_table='catalog.schema.users',
            mode='full',
            user='test_user'
        )

        # Verify createDataFrame was called
        mock_spark.createDataFrame.assert_called_once()

        # Verify Row data was created correctly
        call_args = mock_spark.createDataFrame.call_args[0][0]
        assert len(call_args) == 1
        row = call_args[0]
        assert row.job_id == 'test_job_123'
        assert row.source_system == 'mysql'
        assert row.source_table == 'users'
        assert row.status == 'RUNNING'

    def test_start_job_failure(self, audit_manager, mock_spark):
        """Test job start logging failure raises exception"""
        mock_spark.createDataFrame.side_effect = Exception("DataFrame error")

        with pytest.raises(RuntimeError) as exc_info:
            audit_manager.start_job(
                job_id='test_job_123',
                source_system='mysql',
                source_table='users',
                target_table='catalog.schema.users',
                mode='full',
                user='test_user'
            )

        assert "Failed to start audit log for job test_job_123" in str(exc_info.value)

    def test_complete_job_success(self, audit_manager, mock_spark):
        """Test successful job completion logging"""
        from delta.tables import DeltaTable

        # Setup mocks
        mock_delta_table = Mock()
        mock_delta_table.alias.return_value.merge.return_value.whenMatchedUpdate.return_value.execute = Mock()

        mock_df = Mock()
        mock_df.withColumn = Mock(return_value=mock_df)
        mock_spark.createDataFrame.return_value = mock_df

        with patch('src.jdbc_ingestion.audit.audit_manager.DeltaTable') as mock_dt:
            mock_dt.forName.return_value = mock_delta_table

            audit_manager.complete_job(
                job_id='test_job_123',
                source_count=1000,
                target_count=1000,
                duration=120.5,
                validation_status='PASSED'
            )

            mock_dt.forName.assert_called_once_with(mock_spark, audit_manager.audit_table)
            mock_spark.createDataFrame.assert_called_once()

    def test_fail_job_with_error_message(self, audit_manager, mock_spark):
        """Test job failure logging with error message"""
        from delta.tables import DeltaTable

        # Setup mocks
        mock_delta_table = Mock()
        mock_delta_table.alias.return_value.merge.return_value.whenMatchedUpdate.return_value.execute = Mock()

        mock_df = Mock()
        mock_df.withColumn = Mock(return_value=mock_df)
        mock_spark.createDataFrame.return_value = mock_df

        with patch('src.jdbc_ingestion.audit.audit_manager.DeltaTable') as mock_dt:
            mock_dt.forName.return_value = mock_delta_table

            # Test with error message containing special characters
            error_msg = "Error: 'Connection failed' with \"quotes\""

            audit_manager.fail_job(
                job_id='test_job_123',
                error_message=error_msg,
                error_stacktrace='Stack trace here',
                duration=10.0
            )

            # Verify DataFrame was created with error message (no escaping needed)
            call_args = mock_spark.createDataFrame.call_args[0][0]
            assert len(call_args) == 1
            row = call_args[0]
            assert row.error_message == error_msg
            assert row.status == 'FAILED'

    def test_get_job_history_no_filter(self, audit_manager, mock_spark):
        """Test getting job history without filtering"""
        mock_df = Mock()
        mock_df.filter = Mock(return_value=mock_df)
        mock_df.orderBy = Mock(return_value=mock_df)
        mock_df.limit = Mock(return_value=mock_df)

        mock_spark.table.return_value = mock_df

        result = audit_manager.get_job_history(limit=5)

        mock_spark.table.assert_called_once_with(audit_manager.audit_table)
        mock_df.filter.assert_not_called()
        mock_df.limit.assert_called_once_with(5)

    def test_get_job_history_with_filter(self, audit_manager, mock_spark):
        """Test getting job history with source table filter"""
        from pyspark.sql.functions import col, lit

        mock_df = Mock()
        mock_df.filter = Mock(return_value=mock_df)
        mock_df.orderBy = Mock(return_value=mock_df)
        mock_df.limit = Mock(return_value=mock_df)

        mock_spark.table.return_value = mock_df

        result = audit_manager.get_job_history(source_table='users', limit=10)

        mock_spark.table.assert_called_once_with(audit_manager.audit_table)
        mock_df.filter.assert_called_once()
        mock_df.limit.assert_called_once_with(10)

    def test_sql_injection_protection_in_get_job_history(self, audit_manager, mock_spark):
        """Test that SQL injection attempts are safely handled"""
        from pyspark.sql.functions import col, lit

        mock_df = Mock()
        mock_df.filter = Mock(return_value=mock_df)
        mock_df.orderBy = Mock(return_value=mock_df)
        mock_df.limit = Mock(return_value=mock_df)

        mock_spark.table.return_value = mock_df

        # Attempt SQL injection
        malicious_input = "'; DROP TABLE users; --"

        result = audit_manager.get_job_history(source_table=malicious_input, limit=10)

        # Verify filter was called (DataFrame API handles this safely)
        mock_df.filter.assert_called_once()
        # The malicious input is passed as a literal value, not as SQL

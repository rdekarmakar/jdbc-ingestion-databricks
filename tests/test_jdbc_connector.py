"""Unit tests for JDBCConnector"""

import pytest
from unittest.mock import Mock, MagicMock, patch
from pyspark.sql import SparkSession, DataFrame

from src.jdbc_ingestion.connectors.jdbc_connector import JDBCConnector


class TestJDBCConnector:
    """Test cases for JDBCConnector"""

    @pytest.fixture
    def mock_spark(self):
        """Create a mock SparkSession"""
        return Mock(spec=SparkSession)

    @pytest.fixture
    def connector(self, mock_spark):
        """Create a JDBCConnector instance"""
        jdbc_url = "jdbc:mysql://localhost:3306/testdb"
        properties = {
            'user': 'test_user',
            'password': 'test_pass',
            'driver': 'com.mysql.jdbc.Driver'
        }
        return JDBCConnector(mock_spark, jdbc_url, properties)

    def test_init(self, mock_spark):
        """Test JDBCConnector initialization"""
        jdbc_url = "jdbc:mysql://localhost:3306/testdb"
        properties = {'user': 'test', 'password': 'pass'}

        connector = JDBCConnector(mock_spark, jdbc_url, properties)

        assert connector.spark == mock_spark
        assert connector.jdbc_url == jdbc_url
        assert connector.properties == properties

    def test_read_incremental_validates_table_name(self, connector):
        """Test read_incremental validates table name"""
        with pytest.raises(ValueError) as exc_info:
            connector.read_incremental(
                table="",  # Invalid empty table name
                watermark_column="updated_at",
                watermark_value="2024-01-01"
            )

        assert "Invalid table name" in str(exc_info.value)

    def test_read_incremental_validates_column_name(self, connector):
        """Test read_incremental validates watermark column"""
        with pytest.raises(ValueError) as exc_info:
            connector.read_incremental(
                table="users",
                watermark_column=None,  # Invalid
                watermark_value="2024-01-01"
            )

        assert "Invalid watermark column name" in str(exc_info.value)

    def test_read_incremental_with_watermark(self, connector, mock_spark):
        """Test read_incremental applies watermark filter"""
        mock_df = Mock(spec=DataFrame)
        mock_df.filter = Mock(return_value=mock_df)

        with patch.object(connector, 'read_table', return_value=mock_df):
            result = connector.read_incremental(
                table="users",
                watermark_column="updated_at",
                watermark_value="2024-01-01"
            )

            connector.read_table.assert_called_once_with("users", None)
            mock_df.filter.assert_called_once()

    def test_read_incremental_without_watermark(self, connector, mock_spark):
        """Test read_incremental without watermark (first run)"""
        mock_df = Mock(spec=DataFrame)
        mock_df.filter = Mock(return_value=mock_df)

        with patch.object(connector, 'read_table', return_value=mock_df):
            result = connector.read_incremental(
                table="users",
                watermark_column="updated_at",
                watermark_value=None  # First run
            )

            connector.read_table.assert_called_once_with("users", None)
            mock_df.filter.assert_not_called()

    def test_get_max_value_validates_inputs(self, connector):
        """Test get_max_value validates table and column names"""
        with pytest.raises(ValueError) as exc_info:
            connector.get_max_value(table="", column="id")
        assert "Invalid table name" in str(exc_info.value)

        with pytest.raises(ValueError) as exc_info:
            connector.get_max_value(table="users", column="")
        assert "Invalid column name" in str(exc_info.value)

    def test_get_max_value_success(self, connector):
        """Test get_max_value returns maximum value"""
        mock_df = Mock(spec=DataFrame)
        mock_result_df = Mock(spec=DataFrame)

        # Mock the collect result
        mock_result_df.collect.return_value = [{'max_value': 12345}]
        mock_df.select.return_value = mock_result_df

        with patch.object(connector, 'read_table', return_value=mock_df):
            result = connector.get_max_value(table="users", column="id")

            assert result == 12345
            connector.read_table.assert_called_once_with("users")

    def test_get_max_value_empty_table(self, connector):
        """Test get_max_value with empty table"""
        mock_df = Mock(spec=DataFrame)
        mock_result_df = Mock(spec=DataFrame)

        # Mock empty result
        mock_result_df.collect.return_value = []
        mock_df.select.return_value = mock_result_df

        with patch.object(connector, 'read_table', return_value=mock_df):
            result = connector.get_max_value(table="users", column="id")

            assert result is None

    def test_get_table_count_validates_table(self, connector):
        """Test get_table_count validates table name"""
        with pytest.raises(ValueError) as exc_info:
            connector.get_table_count(table=None)

        assert "Invalid table name" in str(exc_info.value)

    def test_get_table_count_without_where_clause(self, connector):
        """Test get_table_count without filtering"""
        mock_df = Mock(spec=DataFrame)
        mock_df.count.return_value = 5000

        with patch.object(connector, 'read_table', return_value=mock_df):
            count = connector.get_table_count(table="users")

            assert count == 5000
            connector.read_table.assert_called_once_with("users")

    def test_get_table_count_with_where_clause_shows_warning(self, connector, caplog):
        """Test get_table_count with where_clause shows deprecation warning"""
        mock_df = Mock(spec=DataFrame)
        mock_df.collect.return_value = [{'cnt': 100}]

        with patch.object(connector, 'read_query', return_value=mock_df):
            count = connector.get_table_count(
                table="users",
                where_clause="age > 18"
            )

            assert count == 100
            # Check that warning was logged
            assert any("deprecated" in record.message.lower() for record in caplog.records)

    def test_sql_injection_protection_in_table_name(self, connector):
        """Test that malicious table names are validated"""
        malicious_table = "users; DROP TABLE users; --"

        with pytest.raises(ValueError):
            connector.get_max_value(table=malicious_table, column="id")

    def test_connection_test_success(self, connector):
        """Test successful connection test"""
        mock_df = Mock(spec=DataFrame)
        mock_df.collect.return_value = [{'test': 1}]

        with patch.object(connector, 'read_query', return_value=mock_df):
            result = connector.test_connection()

            assert result is True
            connector.read_query.assert_called_once_with("SELECT 1 as test")

    def test_connection_test_failure(self, connector):
        """Test failed connection test"""
        with patch.object(connector, 'read_query', side_effect=Exception("Connection failed")):
            result = connector.test_connection()

            assert result is False

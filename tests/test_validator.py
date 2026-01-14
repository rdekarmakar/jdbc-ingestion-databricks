"""Unit tests for ValidationEngine"""

import pytest
from unittest.mock import Mock, MagicMock
from pyspark.sql import SparkSession

from src.jdbc_ingestion.validation.validator import ValidationEngine, ValidationError


class TestValidationEngine:
    """Test cases for ValidationEngine"""

    @pytest.fixture
    def mock_spark(self):
        """Create a mock SparkSession"""
        return Mock(spec=SparkSession)

    @pytest.fixture
    def validation_config(self):
        """Create a test validation configuration"""
        return {
            'enabled': True,
            'fail_on_error': True,
            'row_count': {
                'enabled': True,
                'tolerance': 0,
                'tolerance_percent': None
            },
            'schema': {
                'enabled': True,
                'check_datatypes': True,
                'required_columns': []
            }
        }

    @pytest.fixture
    def validator(self, mock_spark, validation_config):
        """Create a ValidationEngine instance"""
        return ValidationEngine(mock_spark, validation_config)

    def test_init(self, mock_spark, validation_config):
        """Test ValidationEngine initialization"""
        validator = ValidationEngine(mock_spark, validation_config)
        assert validator.spark == mock_spark
        assert validator.config == validation_config
        assert validator.fail_on_error is True

    def test_row_count_validation_exact_match(self, validator):
        """Test row count validation with exact match"""
        # Should pass without raising exception
        validator.validate_row_count(
            source_count=1000,
            target_count=1000,
            tolerance=0
        )

    def test_row_count_validation_within_tolerance(self, validator):
        """Test row count validation within absolute tolerance"""
        # Should pass with 5 rows difference and tolerance of 10
        validator.validate_row_count(
            source_count=1000,
            target_count=1005,
            tolerance=10
        )

    def test_row_count_validation_exceeds_tolerance(self, validator):
        """Test row count validation exceeds tolerance"""
        with pytest.raises(ValidationError) as exc_info:
            validator.validate_row_count(
                source_count=1000,
                target_count=1020,
                tolerance=10
            )

        assert "ROW_COUNT_MISMATCH" in str(exc_info.value)
        assert "Source: 1000" in str(exc_info.value)
        assert "Target: 1020" in str(exc_info.value)

    def test_row_count_validation_with_percentage_tolerance(self, validator):
        """Test row count validation with percentage-based tolerance"""
        # 2% of 10000 = 200, so 150 difference should pass
        validator.validate_row_count(
            source_count=10000,
            target_count=10150,
            tolerance=0,
            tolerance_percent=2.0
        )

    def test_row_count_validation_percentage_exceeds(self, validator):
        """Test row count validation percentage tolerance exceeded"""
        with pytest.raises(ValidationError):
            # 1% of 10000 = 100, so 150 difference should fail
            validator.validate_row_count(
                source_count=10000,
                target_count=10150,
                tolerance=0,
                tolerance_percent=1.0
            )

    def test_row_count_validation_percentage_from_config(self, mock_spark):
        """Test row count validation uses tolerance_percent from config"""
        config = {
            'enabled': True,
            'fail_on_error': True,
            'row_count': {
                'enabled': True,
                'tolerance': 10,
                'tolerance_percent': 5.0  # 5% tolerance
            }
        }

        validator = ValidationEngine(mock_spark, config)

        # 5% of 1000 = 50, so 40 difference should pass
        validator.validate_row_count(
            source_count=1000,
            target_count=1040,
            tolerance=10
        )

    def test_row_count_validation_uses_max_tolerance(self, validator):
        """Test that validation uses max of absolute and percentage tolerance"""
        # Absolute tolerance: 100
        # Percentage tolerance: 1% of 10000 = 100
        # Should use 100 (max of both)
        validator.validate_row_count(
            source_count=10000,
            target_count=10100,
            tolerance=100,
            tolerance_percent=1.0
        )

        # This should fail as 101 > 100
        with pytest.raises(ValidationError):
            validator.validate_row_count(
                source_count=10000,
                target_count=10101,
                tolerance=100,
                tolerance_percent=1.0
            )

    def test_row_count_validation_disabled(self, mock_spark):
        """Test row count validation when disabled"""
        config = {
            'enabled': True,
            'fail_on_error': True,
            'row_count': {
                'enabled': False  # Disabled
            }
        }

        validator = ValidationEngine(mock_spark, config)

        # Should not raise even with large difference
        validator.validate_row_count(
            source_count=1000,
            target_count=5000,
            tolerance=0
        )

    def test_fail_fast_disabled(self, mock_spark):
        """Test validation continues when fail_on_error is False"""
        config = {
            'enabled': True,
            'fail_on_error': False,  # Disabled
            'row_count': {
                'enabled': True,
                'tolerance': 0
            }
        }

        validator = ValidationEngine(mock_spark, config)

        # Should not raise exception even though counts don't match
        validator.validate_row_count(
            source_count=1000,
            target_count=2000,
            tolerance=0
        )

    def test_fail_fast_with_custom_message(self, validator):
        """Test fail_fast method with custom messages"""
        with pytest.raises(ValidationError) as exc_info:
            validator._fail_fast(
                'TEST_VALIDATION',
                'actual value',
                'expected value'
            )

        error_msg = str(exc_info.value)
        assert 'TEST_VALIDATION' in error_msg
        assert 'actual value' in error_msg
        assert 'expected value' in error_msg

    def test_zero_source_count(self, validator):
        """Test validation with zero source count"""
        # Should pass when both are zero
        validator.validate_row_count(
            source_count=0,
            target_count=0,
            tolerance=0
        )

        # Should fail when target has data but source doesn't
        with pytest.raises(ValidationError):
            validator.validate_row_count(
                source_count=0,
                target_count=100,
                tolerance=0
            )

    def test_large_numbers(self, validator):
        """Test validation with very large row counts"""
        # Test with millions of rows
        validator.validate_row_count(
            source_count=10_000_000,
            target_count=10_000_050,
            tolerance=100,
            tolerance_percent=0.001  # 0.001% of 10M = 100
        )

# Unit Tests for JDBC Ingestion Framework

This directory contains comprehensive unit tests for the JDBC Ingestion Framework.

## Running Tests

### Run all tests
```bash
pytest
```

### Run with coverage report
```bash
pytest --cov=src/jdbc_ingestion --cov-report=html
```

### Run specific test file
```bash
pytest tests/test_audit_manager.py
```

### Run specific test
```bash
pytest tests/test_audit_manager.py::TestAuditManager::test_start_job_success
```

### Run with verbose output
```bash
pytest -v
```

### Run only fast tests (skip slow integration tests)
```bash
pytest -m "not slow"
```

## Test Organization

```
tests/
├── __init__.py
├── test_audit_manager.py      # Tests for AuditManager
├── test_validator.py           # Tests for ValidationEngine
├── test_jdbc_connector.py      # Tests for JDBCConnector
└── README.md                   # This file
```

## Test Categories

Tests are marked with pytest markers:

- `@pytest.mark.unit` - Fast unit tests
- `@pytest.mark.integration` - Integration tests requiring external systems
- `@pytest.mark.slow` - Slow-running tests
- `@pytest.mark.security` - Security-related tests (SQL injection, etc.)

### Run only security tests
```bash
pytest -m security
```

## Coverage Requirements

The project maintains a minimum test coverage of 70%. Coverage reports are generated in:
- Terminal: Shows missing lines
- HTML: `htmlcov/index.html` (open in browser)

## Writing New Tests

### Test Structure
```python
import pytest
from unittest.mock import Mock

class TestYourComponent:
    """Test cases for YourComponent"""

    @pytest.fixture
    def your_fixture(self):
        """Create test fixture"""
        return Mock()

    def test_specific_behavior(self, your_fixture):
        """Test description"""
        # Arrange
        expected = "result"

        # Act
        actual = your_fixture.method()

        # Assert
        assert actual == expected
```

### Best Practices

1. **Use descriptive test names**: Test names should describe what is being tested
2. **Follow AAA pattern**: Arrange, Act, Assert
3. **Mock external dependencies**: Don't make real database calls in unit tests
4. **Test edge cases**: Empty inputs, null values, large numbers, etc.
5. **Test error handling**: Verify exceptions are raised when expected
6. **Test security**: Include tests for SQL injection protection

### Example: Testing SQL Injection Protection
```python
def test_sql_injection_protection(self, component):
    """Verify SQL injection attempts are safely handled"""
    malicious_input = "'; DROP TABLE users; --"

    # Should not execute the malicious SQL
    # Component should use parameterized queries
    result = component.query(table=malicious_input)

    # Verify the input was treated as a literal value
    assert "DROP TABLE" not in result
```

## Dependencies

Test dependencies are defined in `requirements.txt`:
- `pytest` - Test framework
- `pytest-cov` - Coverage plugin
- `pytest-mock` - Mocking utilities

## Continuous Integration

Tests should be run in CI/CD pipelines before merging:
```bash
# In your CI/CD configuration
pytest --cov=src/jdbc_ingestion --cov-fail-under=70
```

This ensures:
- All tests pass
- Code coverage doesn't drop below 70%
- Security tests pass

## Troubleshooting

### Tests fail with import errors
Ensure the package is installed in development mode:
```bash
pip install -e .
```

### Mock-related errors
Make sure you're mocking the correct import path:
```python
# Mock where it's used, not where it's defined
with patch('module.that.uses.it.ClassName'):
    ...
```

### PySpark tests fail
Some tests mock PySpark objects. If you need to test actual Spark functionality:
1. Mark test as `@pytest.mark.integration`
2. Ensure Spark is properly initialized
3. Consider using a local Spark session

## Contributing

When adding new features:
1. Write tests first (TDD approach)
2. Ensure all tests pass
3. Maintain or increase code coverage
4. Add security tests for any user input handling

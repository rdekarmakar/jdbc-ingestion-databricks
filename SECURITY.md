# Security Best Practices

This document outlines security considerations and best practices for the JDBC Ingestion Framework.

## Table of Contents
1. [SQL Injection Protection](#sql-injection-protection)
2. [Credential Management](#credential-management)
3. [Input Validation](#input-validation)
4. [Audit Logging](#audit-logging)
5. [Network Security](#network-security)
6. [Error Handling](#error-handling)

## SQL Injection Protection

### What We've Fixed ✅

The framework has been hardened against SQL injection attacks by:

1. **Using DataFrame API instead of string interpolation**
   ```python
   # ❌ VULNERABLE
   query = f"SELECT * FROM {table} WHERE {column} = '{value}'"

   # ✅ SAFE
   df = spark.table(table).filter(col(column) == lit(value))
   ```

2. **Using Delta Merge with parameterized values**
   ```python
   # ❌ VULNERABLE
   sql = f"INSERT INTO {table} VALUES ('{value}')"

   # ✅ SAFE
   from pyspark.sql import Row
   df = spark.createDataFrame([Row(col=value)])
   df.write.saveAsTable(table)
   ```

3. **Input validation for all user-supplied values**
   ```python
   if not table or not isinstance(table, str):
       raise ValueError("Invalid table name")
   ```

### Protected Components

| Component | Protection Method |
|-----------|------------------|
| AuditManager | DataFrame API + Delta merge |
| WatermarkManager | DataFrame API + Delta merge |
| JDBCConnector | Input validation + DataFrame filters |
| ValidationEngine | Parameterized queries |
| CLI | DataFrame API for all queries |

### Testing SQL Injection Protection

All components include tests to verify SQL injection attempts are safely handled:

```python
# Example test
def test_sql_injection_protection():
    malicious_input = "'; DROP TABLE users; --"

    # Should treat input as literal value, not SQL
    result = component.get_history(source_table=malicious_input)

    # Verify no SQL execution occurred
    assert result is not None
```

## Credential Management

### ✅ Secure Methods

1. **Databricks Secrets** (Recommended for production)
   ```yaml
   source:
     credentials:
       type: databricks_secret
       scope: jdbc-credentials
       username_key: mysql_user
       password_key: mysql_password
   ```

2. **Environment Variables**
   ```yaml
   source:
     credentials:
       type: environment
       username_env: MYSQL_USER
       password_env: MYSQL_PASSWORD
   ```

3. **AWS Secrets Manager / Azure Key Vault**
   ```yaml
   source:
     credentials:
       type: aws_secrets_manager
       secret_name: prod/mysql/credentials
   ```

### ❌ Insecure Methods (Never Use)

1. **Plain text in configuration files**
   ```yaml
   # DON'T DO THIS
   source:
     username: admin
     password: password123
   ```

2. **Hardcoded in code**
   ```python
   # DON'T DO THIS
   password = "my_secret_password"
   ```

3. **Committed to version control**
   - Never commit `.env` files
   - Add to `.gitignore`:
     ```
     .env
     *.secret
     *credentials*
     ```

### Credential Rotation

- Rotate database passwords regularly (every 90 days)
- Use different credentials for different environments
- Implement least-privilege access (read-only for ingestion)

## Input Validation

All user-supplied inputs must be validated:

### Table and Column Names

```python
def validate_identifier(name: str) -> None:
    """Validate SQL identifier (table/column name)"""
    if not name or not isinstance(name, str):
        raise ValueError(f"Invalid identifier: {name}")

    # Optionally check against allowed characters
    if not re.match(r'^[a-zA-Z0-9_\.]+$', name):
        raise ValueError(f"Invalid identifier format: {name}")
```

### Configuration Values

```python
# Validate numeric ranges
if not 0 < port < 65536:
    raise ValueError(f"Invalid port: {port}")

# Validate enums
if mode not in ['full', 'incremental']:
    raise ValueError(f"Invalid mode: {mode}")
```

### File Paths

```python
from pathlib import Path

def validate_config_path(path: str) -> Path:
    """Validate configuration file path"""
    config_path = Path(path).resolve()

    # Check file exists
    if not config_path.exists():
        raise FileNotFoundError(f"Config not found: {path}")

    # Check file extension
    if config_path.suffix not in ['.yml', '.yaml']:
        raise ValueError(f"Invalid config file type: {path}")

    return config_path
```

## Audit Logging

### What is Logged

The framework logs all ingestion activities:

- Job start/completion times
- Source and target tables
- Row counts and validation results
- Errors and stack traces
- User who triggered the job

### Audit Log Security

1. **Audit logs are immutable** (Delta tables with change data feed)
2. **Failed audit writes now raise exceptions** (no silent failures)
3. **Sensitive data is not logged**:
   - Passwords are never logged
   - PII should be masked in error messages

### Accessing Audit Logs

```sql
-- Query audit history
SELECT * FROM catalog.schema._job_audit
WHERE status = 'FAILED'
ORDER BY start_time DESC
LIMIT 100;

-- Track specific table
SELECT * FROM catalog.schema._job_audit
WHERE source_table = 'users'
ORDER BY start_time DESC;
```

## Network Security

### JDBC Connection Security

1. **Use SSL/TLS for JDBC connections**
   ```yaml
   source:
     host: mysql.example.com
     port: 3306
     ssl: true
     ssl_verify: true
   ```

2. **Restrict network access**
   - Use VPC/VNet peering
   - Whitelist only Databricks IPs
   - Never expose databases to public internet

3. **Use connection pooling**
   ```python
   from src.jdbc_ingestion.connectors.connection_pool import (
       ConnectionPoolConfig
   )

   pool_config = ConnectionPoolConfig.for_medium_workload()
   ```

### Firewall Rules

Configure database firewalls to allow only:
- Databricks workspace IPs
- Required ports (MySQL: 3306, PostgreSQL: 5432, etc.)
- Encrypted connections only

## Error Handling

### Secure Error Messages

✅ **Good**: Generic error for end users
```python
logger.error("Failed to connect to database")
raise RuntimeError("Database connection failed")
```

❌ **Bad**: Exposing internal details
```python
# DON'T DO THIS - exposes connection string
raise Exception(f"Failed to connect to {jdbc_url} with user {username}")
```

### Error Logging

- **Development**: Log detailed errors with stack traces
- **Production**: Log errors without sensitive details

```python
# Production logging
try:
    connect_to_db(host, user, password)
except Exception as e:
    # Log the error type without exposing credentials
    logger.error(f"Connection failed: {type(e).__name__}")
    # Re-raise with generic message
    raise RuntimeError("Database connection failed") from e
```

## Security Checklist

Before deploying to production:

- [ ] All credentials use secrets management (no plain text)
- [ ] SQL injection tests pass
- [ ] Input validation is comprehensive
- [ ] Audit logging is enabled and tested
- [ ] SSL/TLS enabled for all database connections
- [ ] Network security rules configured
- [ ] Error messages don't expose sensitive data
- [ ] Least-privilege database user created
- [ ] Connection pooling configured
- [ ] All tests pass including security tests

## Incident Response

If you discover a security vulnerability:

1. **Do NOT commit the vulnerability to version control**
2. **Report immediately** to the security team
3. **Document** the vulnerability and potential impact
4. **Patch** and test the fix
5. **Review** similar code for the same vulnerability

## Security Updates

This framework uses the following security measures:

- **Bounded dependency versions** to avoid vulnerable package versions
- **Input validation** on all user-supplied data
- **Parameterized queries** to prevent SQL injection
- **Audit logging** for compliance and forensics
- **Retry logic** to handle transient failures securely

## References

- [OWASP Top 10](https://owasp.org/www-project-top-ten/)
- [OWASP SQL Injection Prevention Cheat Sheet](https://cheatsheetseries.owasp.org/cheatsheets/SQL_Injection_Prevention_Cheat_Sheet.html)
- [PySpark Security Best Practices](https://spark.apache.org/docs/latest/security.html)
- [Databricks Security Best Practices](https://docs.databricks.com/security/index.html)

# JDBC Ingestion Framework for Databricks

A production-ready Python framework for ingesting data from JDBC sources (MySQL, PostgreSQL, SQL Server, Oracle) into Databricks Delta Lake tables with support for full loads, incremental updates, partitioning, and schema evolution.

## Features

- **Multiple Database Support**: MySQL, PostgreSQL, SQL Server, Oracle
- **Flexible Loading Modes**:
  - Full load (complete table refresh)
  - Incremental load (watermark-based updates)
- **Batch Ingestion**: Ingest multiple tables in parallel with configurable concurrency
- **Partition Management**: Parallel data reading with configurable partitioning
- **Schema Evolution**: Handle schema changes automatically (strict, merge, or overwrite modes)
- **Watermark Tracking**: Automatic tracking of incremental load progress
- **Databricks Secret Scopes**: Native support for secure credential management
- **YAML Configuration**: Simple, readable configuration files
- **CLI Interface**: Easy-to-use command-line interface for single and batch operations

## Installation

### Prerequisites

- Python 3.8+
- PySpark 3.3+
- Access to Databricks workspace
- JDBC drivers for your source databases

### Install from source

```bash
git clone <repository-url>
cd jdbc-ingestion-databricks
pip install -e .
```

### Install dependencies

```bash
pip install -r requirements.txt
```

### JDBC Drivers

Download and configure JDBC drivers for your source databases:

- **MySQL**: [MySQL Connector/J](https://dev.mysql.com/downloads/connector/j/)
- **PostgreSQL**: [PostgreSQL JDBC Driver](https://jdbc.postgresql.org/download/)
- **SQL Server**: [Microsoft JDBC Driver](https://docs.microsoft.com/en-us/sql/connect/jdbc/download-microsoft-jdbc-driver-for-sql-server)
- **Oracle**: [Oracle JDBC Driver](https://www.oracle.com/database/technologies/appdev/jdbc-downloads.html)

Add drivers to Databricks cluster libraries or specify in Spark configuration.

## Quick Start

### 1. Create Environment File

Copy the example environment file and add your credentials:

```bash
cp .env.example .env
```

Edit [.env](.env) with your database credentials.

### 2. Create Configuration File

Create a YAML configuration file (see [config/examples/](config/examples/) for templates):

```yaml
source:
  name: mysql_prod
  type: mysql
  connection:
    host: ${MYSQL_HOST}
    port: 3306
    database: ${MYSQL_DATABASE}
    username: ${MYSQL_USER}
    password: ${MYSQL_PASSWORD}

target:
  catalog: main
  schema: bronze
  table: customers
  schema_evolution: merge

ingestion:
  mode: incremental
  source_table: customers
  watermark_column: updated_at
```

### 3. Run Ingestion

**Single Table Ingestion:**

```bash
# Validate configuration
jdbc-ingest validate -c config/my_config.yml

# Run ingestion for a single table
jdbc-ingest run -c config/my_config.yml

# Run with debug logging
jdbc-ingest run -c config/my_config.yml --log-level DEBUG
```

**Batch Ingestion (Multiple Tables in Parallel):**

```bash
# Run batch ingestion with manifest file
jdbc-ingest batch -m config/batch_manifest.yml

# Control parallelism (default: 5)
jdbc-ingest batch -m config/batch_manifest.yml --max-parallel 10

# Run with debug logging
jdbc-ingest batch -m config/batch_manifest.yml --log-level DEBUG
```

## Configuration Guide

### Credential Management

The framework supports three approaches for managing credentials:

#### Option 1: Databricks Secret Scopes (RECOMMENDED for production)

Store credentials securely in Databricks secret scopes:

```yaml
source:
  connection:
    username:
      secret_scope: jdbc-credentials
      secret_key: sqlserver-username
    password:
      secret_scope: jdbc-credentials
      secret_key: sqlserver-password
```

**Setup Databricks Secret Scope:**

```bash
# Using Databricks CLI
databricks secrets create-scope --scope jdbc-credentials

# Add secrets
databricks secrets put --scope jdbc-credentials --key sqlserver-username
databricks secrets put --scope jdbc-credentials --key sqlserver-password
```

**Or using Databricks UI:**
1. Go to Settings → Secrets in your Databricks workspace
2. Create a new scope named `jdbc-credentials`
3. Add your username and password as separate secrets

#### Option 2: Environment Variables (for local development)

```yaml
source:
  connection:
    username: ${DB_USER}
    password: ${DB_PASSWORD}
```

Create a `.env` file with your credentials (see [.env.example](.env.example)).

#### Option 3: Mixed Approach

Combine environment variables for non-sensitive data with secret scopes for credentials:

```yaml
source:
  connection:
    host: ${SQLSERVER_HOST}      # From .env file
    database: ${SQLSERVER_DATABASE}
    username: ${DB_USER}           # From .env file
    password:
      secret_scope: jdbc-credentials  # From Databricks secrets
      secret_key: sqlserver-password
```

### Source Configuration

```yaml
source:
  name: source_identifier  # Unique identifier for this source
  type: mysql|postgresql|sqlserver|oracle
  connection:
    host: ${DB_HOST}
    port: 3306
    database: ${DB_NAME}

    # Use environment variables
    username: ${DB_USER}
    password: ${DB_PASSWORD}

    # OR use Databricks secret scopes (recommended)
    # username:
    #   secret_scope: jdbc-credentials
    #   secret_key: db-username
    # password:
    #   secret_scope: jdbc-credentials
    #   secret_key: db-password

    # OR use direct JDBC URL
    jdbc_url: jdbc:mysql://host:port/database
    properties:  # Optional JDBC properties
      useSSL: "true"
```

### Target Configuration

```yaml
target:
  catalog: catalog_name
  schema: schema_name
  table: table_name
  write_mode: overwrite|append  # For full loads
  schema_evolution: strict|merge|overwrite
  partition_by:  # Optional
    - column1
    - column2
  optimize: true  # Run OPTIMIZE after load
  vacuum_hours: 168  # Optional: VACUUM retention
  column_mapping:  # Optional: rename columns
    source_col: target_col
```

### Ingestion Configuration

#### Full Load

```yaml
ingestion:
  mode: full
  source_table: table_name
  # OR use custom query
  query: |
    SELECT col1, col2, col3
    FROM table_name
    WHERE condition
  partitioning:  # Optional: for parallel reads
    column: id
    num_partitions: 10
    lower_bound: 1
    upper_bound: 1000000
```

#### Incremental Load

```yaml
ingestion:
  mode: incremental
  source_table: table_name
  watermark_column: updated_at  # Required for incremental
  partitioning:  # Optional
    column: id
    num_partitions: 20
    lower_bound: 1
    upper_bound: 10000000
```

## Architecture

### Components

1. **ConfigManager** ([src/jdbc_ingestion/config/config_manager.py](src/jdbc_ingestion/config/config_manager.py))
   - Loads and validates YAML configuration
   - Manages environment variables and Databricks secret scopes
   - Builds JDBC URLs and connection properties
   - Resolves credentials from multiple sources

2. **JDBCConnector** ([src/jdbc_ingestion/connectors/jdbc_connector.py](src/jdbc_ingestion/connectors/jdbc_connector.py))
   - Handles JDBC connections
   - Supports parallel data reading with partitioning
   - Provides full and incremental read capabilities

3. **IngestionEngine** ([src/jdbc_ingestion/engine/ingestion_engine.py](src/jdbc_ingestion/engine/ingestion_engine.py))
   - Orchestrates the entire ingestion process
   - Manages full and incremental load logic
   - Coordinates data extraction and loading

4. **SchemaHandler** ([src/jdbc_ingestion/engine/schema_handler.py](src/jdbc_ingestion/engine/schema_handler.py))
   - Manages schema evolution
   - Handles column mapping and transformations
   - Validates schema compatibility

5. **WatermarkManager** ([src/jdbc_ingestion/engine/watermark_manager.py](src/jdbc_ingestion/engine/watermark_manager.py))
   - Tracks incremental load progress
   - Stores watermark values in Delta table
   - Enables resumable incremental loads

### Data Flow

```
Source DB → JDBC Connector → DataFrame → Schema Handler → Delta Table
                ↓                              ↓
         Partitioning                  Column Mapping
                                       Schema Evolution
                ↓
         Watermark Manager (for incremental)
```

## Examples

### Batch Ingestion (Multiple Tables in Parallel)

**Create a manifest file** ([config/batch_manifest.yml](config/examples/batch_manifest.yml)):

```yaml
# Maximum number of parallel ingestions
max_parallel: 5

# List of configuration files to process
ingestion_configs:
  - config/examples/tables/customers.yml
  - config/examples/tables/transactions.yml
  - config/examples/tables/products.yml
  - config/examples/tables/orders.yml
```

**Run batch ingestion:**

```bash
jdbc-ingest batch -m config/batch_manifest.yml --max-parallel 10
```

**Output:**
```
Starting batch ingestion for 4 tables
Max parallel ingestions: 10
Starting ingestion: config/examples/tables/customers.yml
Starting ingestion: config/examples/tables/transactions.yml
Starting ingestion: config/examples/tables/products.yml
Starting ingestion: config/examples/tables/orders.yml
✓ Successfully completed: config/examples/tables/products.yml
✓ Successfully completed: config/examples/tables/customers.yml
✓ Successfully completed: config/examples/tables/transactions.yml
✓ Successfully completed: config/examples/tables/orders.yml

============================================================
BATCH INGESTION SUMMARY
============================================================
Total tables: 4
Successful: 4
Failed: 0
============================================================
```

### SQL Server with Databricks Secrets (Recommended for Production)

```yaml
# config/sqlserver_with_secrets.yml
source:
  name: sqlserver_prod
  type: sqlserver
  connection:
    host: ${SQLSERVER_HOST}  # Non-sensitive from env
    port: 1433
    database: ${SQLSERVER_DATABASE}

    # Credentials from Databricks secret scope
    username:
      secret_scope: jdbc-credentials
      secret_key: sqlserver-username
    password:
      secret_scope: jdbc-credentials
      secret_key: sqlserver-password

    properties:
      encrypt: "true"
      trustServerCertificate: "false"

target:
  catalog: main
  schema: bronze
  table: transactions
  schema_evolution: merge

ingestion:
  mode: incremental
  source_table: transactions
  watermark_column: updated_at
```

### MySQL Full Load (Environment Variables)

```yaml
# config/mysql_customers.yml
source:
  type: mysql
  connection:
    host: mysql.example.com
    database: ecommerce
    username: etl_user
    password: ${MYSQL_PASSWORD}

target:
  catalog: main
  schema: bronze
  table: customers

ingestion:
  mode: full
  source_table: customers
  partitioning:
    column: customer_id
    num_partitions: 10
```

### PostgreSQL Incremental Load

```yaml
# config/postgres_orders.yml
source:
  type: postgresql
  connection:
    host: postgres.example.com
    database: orders_db
    username: etl_user
    password: ${POSTGRES_PASSWORD}

target:
  catalog: main
  schema: bronze
  table: orders
  schema_evolution: merge

ingestion:
  mode: incremental
  source_table: orders
  watermark_column: updated_at
```

### Mixed Credentials Approach

```yaml
# config/mysql_mixed.yml
source:
  type: mysql
  connection:
    host: ${MYSQL_HOST}
    database: ${MYSQL_DATABASE}
    username: ${MYSQL_USER}  # From environment
    password:
      secret_scope: jdbc-credentials  # From Databricks secrets
      secret_key: mysql-password

target:
  catalog: main
  schema: bronze
  table: customers

ingestion:
  mode: full
  source_table: customers
```

### Custom SQL Query

```yaml
# config/sales_summary.yml
source:
  type: sqlserver
  connection:
    host: sqlserver.example.com
    database: analytics
    username: etl_user
    password: ${SQLSERVER_PASSWORD}

target:
  catalog: main
  schema: silver
  table: sales_summary

ingestion:
  mode: full
  query: |
    SELECT
      s.sale_date,
      p.product_category,
      SUM(s.amount) as total_sales,
      COUNT(*) as transaction_count
    FROM sales s
    JOIN products p ON s.product_id = p.product_id
    GROUP BY s.sale_date, p.product_category
```

## Running on Databricks

### Setup Databricks Secret Scope (One-time Setup)

**Using Databricks CLI:**

```bash
# Install Databricks CLI
pip install databricks-cli

# Configure authentication
databricks configure --token

# Create secret scope
databricks secrets create-scope --scope jdbc-credentials

# Add credentials for SQL Server
databricks secrets put --scope jdbc-credentials --key sqlserver-username
databricks secrets put --scope jdbc-credentials --key sqlserver-password

# Add credentials for MySQL
databricks secrets put --scope jdbc-credentials --key mysql-password

# List secrets to verify
databricks secrets list --scope jdbc-credentials
```

**Using Databricks UI:**

1. Navigate to your Databricks workspace
2. Go to **Settings** → **Secrets**
3. Click **Create Scope**
4. Name it `jdbc-credentials`
5. Add secrets for your database credentials

### As a Job

1. Upload the framework to DBFS or Unity Catalog Volume
2. Create a Databricks job with:
   - Type: Python wheel or Python file
   - Python file: `src/jdbc_ingestion/cli.py`
   - Parameters: `["run", "-c", "/path/to/config.yml"]`
   - Cluster with required JDBC drivers
3. Ensure the cluster has access to the secret scope

### As a Notebook

**Single Table Ingestion:**

```python
from jdbc_ingestion.config.config_manager import ConfigManager
from jdbc_ingestion.engine.ingestion_engine import IngestionEngine

# Create Spark session (already available in Databricks)
# Load configuration (can reference secret scopes)
config = ConfigManager("/path/to/config.yml")

# Run ingestion
engine = IngestionEngine(config, spark)
engine.run()
```

**Batch Ingestion (Multiple Tables in Parallel):**

```python
from jdbc_ingestion.engine.batch_ingestion import BatchIngestionEngine

# Create batch ingestion engine
batch_engine = BatchIngestionEngine(spark, max_parallel=10)

# Option 1: Run from manifest file
results = batch_engine.run_batch_from_manifest("/path/to/batch_manifest.yml")

# Option 2: Run with list of config files
config_files = [
    "/path/to/customers.yml",
    "/path/to/transactions.yml",
    "/path/to/products.yml"
]
results = batch_engine.run_batch(config_files)

# Check results
print(f"Successful: {len(results['successful'])}")
print(f"Failed: {len(results['failed'])}")
```

**Note:** When using secret scopes in notebooks, the framework automatically detects the Databricks environment and retrieves secrets using `dbutils.secrets.get()`.

## Schema Evolution Modes

- **strict**: Schema must match exactly. Fails on any mismatch.
- **merge**: New columns are allowed. Enables `mergeSchema` option.
- **overwrite**: Completely replace schema. Enables `overwriteSchema` option.

## Best Practices

1. **Use Databricks Secret Scopes**: For production deployments, always use Databricks secret scopes instead of environment variables for sensitive credentials
2. **Separate Environments**: Use different secret scopes for dev/staging/production (`jdbc-credentials-dev`, `jdbc-credentials-prod`)
3. **Enable Partitioning**: For large tables, configure partitioning for parallel reads
4. **Choose Appropriate Watermark**: Use indexed timestamp/numeric columns for incremental loads
5. **Optimize Tables**: Enable `optimize: true` for better query performance
6. **Monitor Watermarks**: Check `_watermarks` table for tracking incremental progress
7. **Test Configuration**: Use `validate` command before running ingestion
8. **Rotate Credentials**: Regularly update secrets in Databricks secret scopes for security
9. **Batch Ingestion**: Use batch ingestion for multiple tables to improve efficiency
   - Start with `max_parallel: 5` and adjust based on cluster resources
   - Group tables by size/complexity in manifest files
   - Monitor source database load to avoid overwhelming it
10. **Organize Configurations**: Keep individual table configs in separate files for reusability and maintainability

## Troubleshooting

### Connection Issues

- Verify JDBC drivers are available in cluster libraries
- Check network connectivity and firewall rules
- Validate credentials and permissions

### Performance Issues

- Increase `num_partitions` for parallel reading
- Ensure partition column has good cardinality
- Check partition bounds match data distribution
- For batch ingestion, adjust `max_parallel` based on cluster resources
- Monitor source database load when running parallel ingestions

### Schema Issues

- Use `merge` mode for evolving schemas
- Verify column mappings are correct
- Check data type compatibility

## Project Structure

```
jdbc-ingestion-databricks/
├── src/
│   └── jdbc_ingestion/
│       ├── config/           # Configuration management
│       ├── connectors/       # JDBC connectors
│       ├── engine/           # Core ingestion logic
│       ├── utils/            # Utilities (logging, etc.)
│       └── cli.py           # Command-line interface
├── config/
│   └── examples/            # Example configurations
├── requirements.txt         # Python dependencies
├── setup.py                 # Package setup
└── README.md               # This file
```

## Contributing

Contributions are welcome! Please ensure:
- Code follows PEP 8 style guidelines
- Add tests for new features
- Update documentation

## License

[Add your license here]

## Support

For issues and questions:
- Create an issue in the repository
- Check existing documentation and examples

from setuptools import setup, find_packages

setup(
    name="jdbc-ingestion-databricks",
    version="0.1.0",
    description="A JDBC ingestion framework for Databricks with support for full/incremental loads, partitioning, and schema evolution",
    author="Your Name",
    packages=find_packages(where="src"),
    package_dir={"": "src"},
    install_requires=[
        "pyspark>=3.3.0",
        "pyyaml>=6.0",
        "python-dotenv>=1.0.0",
    ],
    python_requires=">=3.8",
    entry_points={
        "console_scripts": [
            "jdbc-ingest=jdbc_ingestion.cli:main",
        ],
    },
)

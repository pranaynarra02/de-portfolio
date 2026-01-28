"""
ETL Pipeline Scripts Package

This package contains all the core ETL scripts:
- extract: Data extraction from various sources
- transform: Data transformation and business logic
- load: Data loading to destinations
- utils: Utility functions and helpers
"""

from .extract import (
    APIExtractor,
    CSVExtractor,
    DatabaseExtractor,
    extract_api_data,
    extract_csv_data,
    extract_db_data
)

from .transform import (
    clean_sales_data,
    calculate_revenue,
    calculate_profit_margin,
    aggregate_sales,
    calculate_kpis,
    create_date_dimension
)

from .load import (
    DatabaseLoader,
    FileLoader,
    S3Loader,
    load_to_postgres,
    save_to_parquet,
    save_to_csv,
    load_to_s3
)

from .utils import (
    Config,
    ConnectionManager,
    get_db_connection,
    log_pipeline_run,
    validate_schema,
    validate_data_quality
)

__all__ = [
    # Extract
    'APIExtractor',
    'CSVExtractor',
    'DatabaseExtractor',
    'extract_api_data',
    'extract_csv_data',
    'extract_db_data',
    # Transform
    'clean_sales_data',
    'calculate_revenue',
    'calculate_profit_margin',
    'aggregate_sales',
    'calculate_kpis',
    'create_date_dimension',
    # Load
    'DatabaseLoader',
    'FileLoader',
    'S3Loader',
    'load_to_postgres',
    'save_to_parquet',
    'save_to_csv',
    'load_to_s3',
    # Utils
    'Config',
    'ConnectionManager',
    'get_db_connection',
    'log_pipeline_run',
    'validate_schema',
    'validate_data_quality',
]

__version__ = '1.0.0'
__author__ = 'Data Engineering Team'

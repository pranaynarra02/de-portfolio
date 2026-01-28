"""
Utility functions for the ETL pipeline.

Provides:
- Database connection management
- Logging helpers
- Configuration management
- Data validation utilities
"""
import os
import logging
import json
from datetime import datetime
from typing import Dict, Any, Optional, List
from pathlib import Path
from sqlalchemy import create_engine, text
from sqlalchemy.engine import Engine
import pandas as pd

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)


# ============================================================================
# Configuration Management
# ============================================================================

class Config:
    """Configuration manager for ETL pipeline"""

    def __init__(self, config_path: Optional[str] = None):
        self.config = {}
        if config_path:
            self.load_from_file(config_path)
        else:
            self.load_from_env()

    def load_from_file(self, config_path: str):
        """Load configuration from JSON file"""
        config_file = Path(config_path)
        if config_file.exists():
            with open(config_file, 'r') as f:
                self.config = json.load(f)
            logger.info(f"Loaded configuration from {config_path}")
        else:
            logger.warning(f"Config file not found: {config_path}")

    def load_from_env(self):
        """Load configuration from environment variables"""
        self.config = {
            'database': {
                'host': os.getenv('DB_HOST', 'localhost'),
                'port': int(os.getenv('DB_PORT', '5432')),
                'user': os.getenv('DB_USER', 'admin'),
                'password': os.getenv('DB_PASSWORD', 'admin'),
                'database': os.getenv('DB_NAME', 'sales_dw')
            },
            'api': {
                'base_url': os.getenv('API_BASE_URL'),
                'api_key': os.getenv('API_KEY')
            },
            'aws': {
                'access_key_id': os.getenv('AWS_ACCESS_KEY_ID'),
                'secret_access_key': os.getenv('AWS_SECRET_ACCESS_KEY'),
                'region': os.getenv('AWS_DEFAULT_REGION', 'us-east-1'),
                's3_bucket': os.getenv('S3_BUCKET')
            },
            'paths': {
                'data_dir': os.getenv('DATA_DIR', './data'),
                'log_dir': os.getenv('LOG_DIR', './logs'),
                'temp_dir': os.getenv('TEMP_DIR', '/tmp/etl')
            }
        }
        logger.info("Loaded configuration from environment variables")

    def get(self, key: str, default: Any = None) -> Any:
        """Get configuration value"""
        keys = key.split('.')
        value = self.config
        for k in keys:
            if isinstance(value, dict) and k in value:
                value = value[k]
            else:
                return default
        return value

    def set(self, key: str, value: Any):
        """Set configuration value"""
        keys = key.split('.')
        config = self.config
        for k in keys[:-1]:
            if k not in config:
                config[k] = {}
            config = config[k]
        config[keys[-1]] = value

    def save(self, filepath: str):
        """Save configuration to file"""
        with open(filepath, 'w') as f:
            json.dump(self.config, f, indent=2)
        logger.info(f"Saved configuration to {filepath}")


# ============================================================================
# Database Connection Management
# ============================================================================

class ConnectionManager:
    """Manager for database connections"""

    _engines: Dict[str, Engine] = {}

    @classmethod
    def get_connection(
        cls,
        conn_id: Optional[str] = None,
        connection_string: Optional[str] = None
    ) -> Engine:
        """
        Get database connection (engine)

        Args:
            conn_id: Airflow connection ID
            connection_string: Direct connection string

        Returns:
            SQLAlchemy Engine
        """
        if conn_id:
            from airflow.hooks.base import BaseHook

            # Check cache
            if conn_id in cls._engines:
                return cls._engines[conn_id]

            connection = BaseHook.get_connection(conn_id)

            # Build connection string based on dialect
            if connection.conn_type == 'postgres':
                connection_string = (
                    f"postgresql://{connection.login}:{connection.password}"
                    f"@{connection.host}:{connection.port}/{connection.schema}"
                )
            elif connection.conn_type == 'mysql':
                connection_string = (
                    f"mysql+pymysql://{connection.login}:{connection.password}"
                    f"@{connection.host}:{connection.port}/{connection.schema}"
                )
            else:
                raise ValueError(f"Unsupported connection type: {connection.conn_type}")

        if not connection_string:
            raise ValueError("Must provide connection_string or conn_id")

        # Create and cache engine
        engine = create_engine(connection_string, pool_pre_ping=True)
        if conn_id:
            cls._engines[conn_id] = engine

        return engine

    @classmethod
    def close_all(cls):
        """Close all cached connections"""
        for engine in cls._engines.values():
            engine.dispose()
        cls._engines.clear()


def get_db_connection(
    conn_id: Optional[str] = None,
    connection_string: Optional[str] = None
) -> Engine:
    """
    Convenience function to get database connection

    Args:
        conn_id: Airflow connection ID
        connection_string: Direct connection string

    Returns:
        SQLAlchemy Engine
    """
    return ConnectionManager.get_connection(conn_id, connection_string)


# ============================================================================
# Logging Utilities
# ============================================================================

class PipelineLogger:
    """Structured logger for ETL pipelines"""

    def __init__(self, pipeline_name: str, log_dir: Optional[str] = None):
        self.pipeline_name = pipeline_name
        self.log_dir = Path(log_dir or './logs')
        self.log_dir.mkdir(parents=True, exist_ok=True)

        # Setup file handler
        log_file = self.log_dir / f"{pipeline_name}_{datetime.now().strftime('%Y%m%d')}.log"
        file_handler = logging.FileHandler(log_file)
        file_handler.setFormatter(
            logging.Formatter('%(asctime)s - %(name)s - %(levelname)s - %(message)s')
        )

        # Get logger
        self.logger = logging.getLogger(pipeline_name)
        self.logger.addHandler(file_handler)

    def log_start(self, metadata: Optional[Dict[str, Any]] = None):
        """Log pipeline start"""
        self.logger.info(f"Starting pipeline: {self.pipeline_name}")
        if metadata:
            self.logger.info(f"Metadata: {json.dumps(metadata, indent=2)}")

    def log_complete(self, metadata: Optional[Dict[str, Any]] = None):
        """Log pipeline completion"""
        self.logger.info(f"Completed pipeline: {self.pipeline_name}")
        if metadata:
            self.logger.info(f"Results: {json.dumps(metadata, indent=2)}")

    def log_error(self, error: Exception, metadata: Optional[Dict[str, Any]] = None):
        """Log pipeline error"""
        self.logger.error(f"Error in pipeline {self.pipeline_name}: {str(error)}")
        if metadata:
            self.logger.error(f"Error context: {json.dumps(metadata, indent=2)}")

    def log_stage(
        self,
        stage: str,
        status: str,
        metadata: Optional[Dict[str, Any]] = None
    ):
        """Log pipeline stage"""
        self.logger.info(f"Stage: {stage} - Status: {status}")
        if metadata:
            self.logger.info(f"Stage details: {json.dumps(metadata, indent=2)}")


def log_pipeline_run(
    pipeline_name: str,
    status: str,
    records_processed: Optional[int] = None,
    start_time: Optional[datetime] = None,
    end_time: Optional[datetime] = None,
    error_message: Optional[str] = None,
    metadata: Optional[Dict[str, Any]] = None
):
    """
    Log pipeline execution to database

    Args:
        pipeline_name: Name of the pipeline
        status: Execution status ('success', 'failed', 'running')
        records_processed: Number of records processed
        start_time: Pipeline start time
        end_time: Pipeline end time
        error_message: Error message if failed
        metadata: Additional metadata
    """
    from sqlalchemy import create_engine, text
    import os

    # Get connection
    conn_string = os.getenv('AIRFLOW_CONN_WAREHOUSE_DB')
    if not conn_string:
        conn_string = "postgresql://admin:admin@localhost:5432/sales_dw"

    engine = create_engine(conn_string)

    # Create log table if not exists
    create_table_sql = """
    CREATE TABLE IF NOT EXISTS etl_pipeline_log (
        id SERIAL PRIMARY KEY,
        pipeline_name VARCHAR(255) NOT NULL,
        status VARCHAR(50) NOT NULL,
        start_time TIMESTAMP,
        end_time TIMESTAMP,
        duration_seconds INTEGER,
        records_processed INTEGER,
        error_message TEXT,
        metadata JSONB,
        created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
    )
    """

    with engine.connect() as conn:
        conn.execute(text(create_table_sql))

        # Calculate duration
        duration = None
        if start_time and end_time:
            duration = int((end_time - start_time).total_seconds())

        # Insert log record
        insert_sql = """
        INSERT INTO etl_pipeline_log (
            pipeline_name, status, start_time, end_time, duration_seconds,
            records_processed, error_message, metadata
        ) VALUES (
            :pipeline_name, :status, :start_time, :end_time, :duration_seconds,
            :records_processed, :error_message, :metadata
        )
        """

        conn.execute(text(insert_sql), {
            'pipeline_name': pipeline_name,
            'status': status,
            'start_time': start_time,
            'end_time': end_time,
            'duration_seconds': duration,
            'records_processed': records_processed,
            'error_message': error_message,
            'metadata': json.dumps(metadata) if metadata else None
        })

        conn.commit()

    logger.info(f"Logged pipeline run: {pipeline_name} - {status}")


# ============================================================================
# Data Validation Utilities
# ============================================================================

def validate_schema(
    df: pd.DataFrame,
    required_columns: List[str],
    column_types: Optional[Dict[str, str]] = None
) -> bool:
    """
    Validate DataFrame schema

    Args:
        df: DataFrame to validate
        required_columns: List of required column names
        column_types: Dictionary of {column: expected_type}

    Returns:
        True if valid, raises ValueError if not
    """
    # Check required columns
    missing_columns = set(required_columns) - set(df.columns)
    if missing_columns:
        raise ValueError(f"Missing required columns: {missing_columns}")

    # Check column types
    if column_types:
        for col, expected_type in column_types.items():
            if col in df.columns:
                actual_type = str(df[col].dtype)
                if expected_type not in actual_type:
                    raise ValueError(
                        f"Column {col} has type {actual_type}, "
                        f"expected {expected_type}"
                    )

    logger.info("Schema validation passed")
    return True


def validate_data_quality(
    df: pd.DataFrame,
    rules: Dict[str, Any]
) -> Dict[str, Any]:
    """
    Validate data quality based on rules

    Rules format:
    {
        'no_nulls': ['col1', 'col2'],
        'no_duplicates': ['col3'],
        'range_checks': {'col4': (0, 100)},
        'value_checks': {'col5': ['allowed', 'values']}
    }

    Args:
        df: DataFrame to validate
        rules: Validation rules

    Returns:
        Dictionary with validation results
    """
    results = {
        'is_valid': True,
        'issues': []
    }

    # Check for nulls
    if 'no_nulls' in rules:
        for col in rules['no_nulls']:
            null_count = df[col].isna().sum()
            if null_count > 0:
                results['is_valid'] = False
                results['issues'].append(f"Column {col} has {null_count} null values")

    # Check for duplicates
    if 'no_duplicates' in rules:
        for col in rules['no_duplicates']:
            dup_count = df[col].duplicated().sum()
            if dup_count > 0:
                results['is_valid'] = False
                results['issues'].append(f"Column {col} has {dup_count} duplicate values")

    # Range checks
    if 'range_checks' in rules:
        for col, (min_val, max_val) in rules['range_checks'].items():
            out_of_range = ((df[col] < min_val) | (df[col] > max_val)).sum()
            if out_of_range > 0:
                results['is_valid'] = False
                results['issues'].append(
                    f"Column {col} has {out_of_range} values outside range [{min_val}, {max_val}]"
                )

    # Value checks
    if 'value_checks' in rules:
        for col, allowed_values in rules['value_checks'].items():
            invalid = ~df[col].isin(allowed_values)
            invalid_count = invalid.sum()
            if invalid_count > 0:
                results['is_valid'] = False
                results['issues'].append(
                    f"Column {col} has {invalid_count} invalid values"
                )

    if results['is_valid']:
        logger.info("Data quality validation passed")
    else:
        logger.warning(f"Data quality issues found: {results['issues']}")

    return results


# ============================================================================
# Performance Utilities
# ============================================================================

def monitor_performance(func):
    """Decorator to monitor function performance"""
    import time
    from functools import wraps

    @wraps(func)
    def wrapper(*args, **kwargs):
        start_time = time.time()
        result = func(*args, **kwargs)
        end_time = time.time()

        duration = end_time - start_time
        logger.info(f"{func.__name__} executed in {duration:.2f} seconds")

        return result

    return wrapper


def chunk_dataframe(df: pd.DataFrame, chunk_size: int) -> List[pd.DataFrame]:
    """
    Split DataFrame into chunks

    Args:
        df: DataFrame to chunk
        chunk_size: Number of rows per chunk

    Returns:
        List of DataFrame chunks
    """
    chunks = []
    for i in range(0, len(df), chunk_size):
        chunk = df.iloc[i:i + chunk_size]
        chunks.append(chunk)

    logger.info(f"Split DataFrame into {len(chunks)} chunks of size {chunk_size}")
    return chunks


# ============================================================================
# Retry Utilities
# ============================================================================

def retry_on_failure(max_retries: int = 3, delay: int = 5):
    """Decorator to retry function on failure"""
    import time
    from functools import wraps

    def decorator(func):
        @wraps(func)
        def wrapper(*args, **kwargs):
            for attempt in range(max_retries):
                try:
                    return func(*args, **kwargs)
                except Exception as e:
                    if attempt == max_retries - 1:
                        raise
                    logger.warning(
                        f"{func.__name__} failed (attempt {attempt + 1}/{max_retries}): {e}"
                    )
                    time.sleep(delay)
            return None
        return wrapper
    return decorator

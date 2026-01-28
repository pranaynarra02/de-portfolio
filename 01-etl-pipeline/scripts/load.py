"""
Load module for writing processed data to various destinations.

Supports:
- PostgreSQL
- MySQL
- Parquet files
- CSV files
- AWS S3
"""
import os
import pandas as pd
from typing import Optional, Dict, Any, List
from sqlalchemy import create_engine, text, inspect
from sqlalchemy.engine import Engine
from sqlalchemy.types import TypeDecorator
import logging
from pathlib import Path
import boto3
import io
import gzip
from io import StringIO

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


class DataLoader:
    """Base class for loading data"""

    def __init__(self, config: Optional[Dict[str, Any]] = None):
        self.config = config or {}

    def load(self, df: pd.DataFrame) -> Any:
        """Load data to destination"""
        raise NotImplementedError


class DatabaseLoader(DataLoader):
    """Load data to relational database"""

    def __init__(
        self,
        connection_string: str,
        if_exists: str = 'append',  # 'fail', 'replace', 'append'
        chunksize: Optional[int] = None
    ):
        super().__init__()
        self.connection_string = connection_string
        self.if_exists = if_exists
        self.chunksize = chunksize
        self.engine: Optional[Engine] = None

    def _get_engine(self) -> Engine:
        """Get or create database engine"""
        if self.engine is None:
            self.engine = create_engine(self.connection_string)
        return self.engine

    def load(
        self,
        df: pd.DataFrame,
        table_name: str,
        schema: Optional[str] = 'public',
        dtype: Optional[Dict[str, Any]] = None,
        method: str = 'multi',
        index: bool = False
    ) -> int:
        """
        Load DataFrame to database table

        Args:
            df: DataFrame to load
            table_name: Target table name
            schema: Schema name
            dtype: Column data types
            method: Insert method ('multi' or 'single')
            index: Include DataFrame index

        Returns:
            Number of rows loaded
        """
        engine = self._get_engine()

        qualified_name = f"{schema}.{table_name}" if schema else table_name
        logger.info(f"Loading {len(df)} rows to {qualified_name}")

        # Create schema if not exists
        if schema:
            inspector = inspect(engine)
            if schema not in inspector.get_schema_names():
                with engine.connect() as conn:
                    conn.execute(text(f"CREATE SCHEMA IF NOT EXISTS {schema}"))
                    conn.commit()
                logger.info(f"Created schema: {schema}")

        # Load data
        df.to_sql(
            name=table_name,
            con=engine,
            schema=schema,
            if_exists=self.if_exists,
            index=index,
            chunksize=self.chunksize,
            dtype=dtype,
            method=method
        )

        logger.info(f"Successfully loaded {len(df)} rows to {qualified_name}")
        return len(df)

    def upsert(
        self,
        df: pd.DataFrame,
        table_name: str,
        key_columns: List[str],
        schema: Optional[str] = 'public'
    ) -> int:
        """
        Perform upsert (update if exists, insert if new)

        Args:
            df: DataFrame to upsert
            table_name: Target table name
            key_columns: Columns to match for updates
            schema: Schema name

        Returns:
            Number of rows upserted
        """
        engine = self._get_engine()
        qualified_name = f"{schema}.{table_name}" if schema else table_name

        # Get existing keys
        key_values = df[key_columns].apply(
            lambda row: tuple(row), axis=1
        ).tolist()

        # Check which rows exist
        key_placeholders = ', '.join(['%s'] * len(key_columns))
        existing_query = f"""
            SELECT {', '.join(key_columns)}
            FROM {qualified_name}
            WHERE ({', '.join(key_columns)}) IN (
                SELECT {', '.join([f"kv.col{i}" for i in range(len(key_columns))])}
                FROM (VALUES {', '.join(['(%s)'] * len(key_values))})
                AS kv({', '.join([f"col{i}" for i in range(len(key_columns))])})
            )
        """

        with engine.connect() as conn:
            result = conn.execute(text(existing_query), key_values * len(key_columns))
            existing_keys = result.fetchall()

        existing_set = set(existing_keys)
        new_rows = []
        update_rows = []

        for _, row in df.iterrows():
            row_key = tuple(row[col] for col in key_columns)
            if row_key in existing_set:
                update_rows.append(row)
            else:
                new_rows.append(row)

        # Insert new rows
        if new_rows:
            new_df = pd.DataFrame(new_rows)
            self.load(new_df, table_name, schema=schema, if_exists='append')
            logger.info(f"Inserted {len(new_df)} new rows")

        # Update existing rows
        if update_rows:
            update_df = pd.DataFrame(update_rows)
            self._update_rows(update_df, table_name, key_columns, schema)
            logger.info(f"Updated {len(update_df)} rows")

        return len(df)

    def _update_rows(
        self,
        df: pd.DataFrame,
        table_name: str,
        key_columns: List[str],
        schema: str
    ):
        """Update existing rows in database"""
        engine = self._get_engine()
        qualified_name = f"{schema}.{table_name}" if schema else table_name

        # Build update statement
        update_columns = [col for col in df.columns if col not in key_columns]

        with engine.connect() as conn:
            for _, row in df.iterrows():
                set_clause = ', '.join([f"{col} = %s" for col in update_columns])
                where_clause = ' AND '.join([f"{col} = %s" for col in key_columns])

                query = f"""
                    UPDATE {qualified_name}
                    SET {set_clause}
                    WHERE {where_clause}
                """

                values = [row[col] for col in update_columns] + \
                        [row[col] for col in key_columns]

                conn.execute(text(query), values)

            conn.commit()

    def create_table_from_df(
        self,
        df: pd.DataFrame,
        table_name: str,
        schema: Optional[str] = 'public',
        primary_keys: Optional[List[str]] = None
    ):
        """
        Create table based on DataFrame schema

        Args:
            df: DataFrame to base schema on
            table_name: Table name
            schema: Schema name
            primary_keys: Primary key columns
        """
        engine = self._get_engine()

        # Get SQLAlchemy types from DataFrame dtypes
        type_mapping = {
            'object': 'VARCHAR(255)',
            'int64': 'BIGINT',
            'float64': 'DOUBLE PRECISION',
            'bool': 'BOOLEAN',
            'datetime64[ns]': 'TIMESTAMP',
            'timedelta64[ns]': 'INTERVAL',
        }

        columns = []
        for col, dtype in df.dtypes.items():
            sql_type = type_mapping.get(str(dtype), 'VARCHAR(255)')
            columns.append(f"{col} {sql_type}")

        # Add primary key constraint
        if primary_keys:
            pk_constraint = f", PRIMARY KEY ({', '.join(primary_keys)})"
        else:
            pk_constraint = ''

        qualified_name = f"{schema}.{table_name}" if schema else table_name

        create_sql = f"""
            CREATE TABLE IF NOT EXISTS {qualified_name} (
                {', '.join(columns)}{pk_constraint}
            )
        """

        with engine.connect() as conn:
            conn.execute(text(create_sql))
            conn.commit()

        logger.info(f"Created table: {qualified_name}")

    def execute_sql(self, sql: str, params: Optional[Dict[str, Any]] = None):
        """
        Execute raw SQL statement

        Args:
            sql: SQL statement
            params: Query parameters
        """
        engine = self._get_engine()

        with engine.connect() as conn:
            result = conn.execute(text(sql), params or {})
            conn.commit()

        logger.info(f"Executed SQL: {sql[:100]}...")
        return result

    def close(self):
        """Close database connection"""
        if self.engine:
            self.engine.dispose()
            self.engine = None


class FileLoader(DataLoader):
    """Load data to file formats"""

    def __init__(self, base_path: str):
        super().__init__()
        self.base_path = Path(base_path)
        self.base_path.mkdir(parents=True, exist_ok=True)

    def load_parquet(
        self,
        df: pd.DataFrame,
        filename: str,
        compression: str = 'snappy',
        partition_cols: Optional[List[str]] = None
    ) -> str:
        """
        Save DataFrame as Parquet file

        Args:
            df: DataFrame to save
            filename: Output filename
            compression: Compression type
            partition_cols: Columns to partition by

        Returns:
            Full file path
        """
        filepath = self.base_path / filename

        df.to_parquet(
            filepath,
            engine='pyarrow',
            compression=compression,
            partition_cols=partition_cols,
            index=False
        )

        logger.info(f"Saved {len(df)} rows to {filepath}")
        return str(filepath)

    def load_csv(
        self,
        df: pd.DataFrame,
        filename: str,
        compression: Optional[str] = 'gzip',
        **kwargs
    ) -> str:
        """
        Save DataFrame as CSV file

        Args:
            df: DataFrame to save
            filename: Output filename
            compression: Compression type
            **kwargs: Additional arguments for to_csv

        Returns:
            Full file path
        """
        filepath = self.base_path / filename

        df.to_csv(
            filepath,
            compression=compression,
            index=False,
            **kwargs
        )

        logger.info(f"Saved {len(df)} rows to {filepath}")
        return str(filepath)

    def load_json(
        self,
        df: pd.DataFrame,
        filename: str,
        orient: str = 'records'
    ) -> str:
        """
        Save DataFrame as JSON file

        Args:
            df: DataFrame to save
            filename: Output filename
            orient: JSON orientation

        Returns:
            Full file path
        """
        filepath = self.base_path / filename

        df.to_json(filepath, orient=orient, indent=2)

        logger.info(f"Saved {len(df)} rows to {filepath}")
        return str(filepath)


class S3Loader(DataLoader):
    """Load data to AWS S3"""

    def __init__(
        self,
        bucket_name: str,
        aws_access_key_id: Optional[str] = None,
        aws_secret_access_key: Optional[str] = None,
        region_name: str = 'us-east-1'
    ):
        super().__init__()

        if aws_access_key_id and aws_secret_access_key:
            self.s3 = boto3.client(
                's3',
                aws_access_key_id=aws_access_key_id,
                aws_secret_access_key=aws_secret_access_key,
                region_name=region_name
            )
        else:
            # Use default credential chain
            self.s3 = boto3.client('s3', region_name=region_name)

        self.bucket_name = bucket_name

    def load_parquet(
        self,
        df: pd.DataFrame,
        key: str,
        compression: str = 'snappy'
    ) -> str:
        """
        Upload DataFrame as Parquet to S3

        Args:
            df: DataFrame to upload
            key: S3 object key
            compression: Compression type

        Returns:
            S3 URI
        """
        import io

        buffer = io.BytesIO()
        df.to_parquet(buffer, compression=compression, index=False)
        buffer.seek(0)

        self.s3.upload_fileobj(buffer, self.bucket_name, key)

        s3_uri = f"s3://{self.bucket_name}/{key}"
        logger.info(f"Uploaded {len(df)} rows to {s3_uri}")
        return s3_uri

    def load_csv(
        self,
        df: pd.DataFrame,
        key: str,
        compression: bool = True
    ) -> str:
        """
        Upload DataFrame as CSV to S3

        Args:
            df: DataFrame to upload
            key: S3 object key
            compression: Whether to compress

        Returns:
            S3 URI
        """
        buffer = StringIO()

        if compression:
            import gzip
            buffer = StringIO()
            with gzip.GzipFile(fileobj=io.BytesIO(), mode='w') as gz:
                df.to_csv(gz, index=False)
            buffer.seek(0)
            key += '.gz'
        else:
            df.to_csv(buffer, index=False)
            buffer.seek(0)

        self.s3.put_object(
            Bucket=self.bucket_name,
            Key=key,
            Body=buffer.getvalue()
        )

        s3_uri = f"s3://{self.bucket_name}/{key}"
        logger.info(f"Uploaded {len(df)} rows to {s3_uri}")
        return s3_uri


# ============================================================================
# Convenience Functions
# ============================================================================

def load_to_postgres(
    df: pd.DataFrame,
    table_name: str,
    connection_string: Optional[str] = None,
    conn_id: Optional[str] = None,
    if_exists: str = 'append',
    **kwargs
) -> int:
    """
    Load DataFrame to PostgreSQL

    Args:
        df: DataFrame to load
        table_name: Target table name
        connection_string: Connection string
        conn_id: Airflow connection ID
        if_exists: Table handling strategy
        **kwargs: Additional arguments

    Returns:
        Number of rows loaded
    """
    if conn_id:
        from airflow.hooks.base import BaseHook
        connection = BaseHook.get_connection(conn_id)
        connection_string = (
            f"postgresql://{connection.login}:{connection.password}"
            f"@{connection.host}:{connection.port}/{connection.schema}"
        )

    if not connection_string:
        raise ValueError("Must provide connection_string or conn_id")

    loader = DatabaseLoader(connection_string, if_exists=if_exists)
    return loader.load(df, table_name, **kwargs)


def save_to_parquet(
    df: pd.DataFrame,
    filepath: str,
    **kwargs
) -> str:
    """
    Save DataFrame as Parquet file

    Args:
        df: DataFrame to save
        filepath: Output file path
        **kwargs: Additional arguments

    Returns:
        Full file path
    """
    path = Path(filepath)
    loader = FileLoader(base_path=str(path.parent))
    return loader.load_parquet(df, path.name, **kwargs)


def save_to_csv(
    df: pd.DataFrame,
    filepath: str,
    **kwargs
) -> str:
    """
    Save DataFrame as CSV file

    Args:
        df: DataFrame to save
        filepath: Output file path
        **kwargs: Additional arguments

    Returns:
        Full file path
    """
    path = Path(filepath)
    loader = FileLoader(base_path=str(path.parent))
    return loader.load_csv(df, path.name, **kwargs)


def load_to_s3(
    df: pd.DataFrame,
    bucket: str,
    key: str,
    format: str = 'parquet',
    **kwargs
) -> str:
    """
    Load DataFrame to S3

    Args:
        df: DataFrame to load
        bucket: S3 bucket name
        key: S3 object key
        format: File format ('parquet' or 'csv')
        **kwargs: Additional arguments

    Returns:
        S3 URI
    """
    loader = S3Loader(bucket_name=bucket)

    if format == 'parquet':
        return loader.load_parquet(df, key, **kwargs)
    elif format == 'csv':
        return loader.load_csv(df, key, **kwargs)
    else:
        raise ValueError(f"Unsupported format: {format}")


def create_database_tables(df: pd.DataFrame, table_name: str, conn_id: str):
    """
    Create database table from DataFrame schema

    Args:
        df: DataFrame with desired schema
        table_name: Table name to create
        conn_id: Airflow connection ID
    """
    from airflow.hooks.base import BaseHook
    connection = BaseHook.get_connection(conn_id)

    connection_string = (
        f"postgresql://{connection.login}:{connection.password}"
        f"@{connection.host}:{connection.port}/{connection.schema}"
    )

    loader = DatabaseLoader(connection_string)
    loader.create_table_from_df(df, table_name)

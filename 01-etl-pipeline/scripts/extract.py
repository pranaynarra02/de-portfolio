"""
Extract module for pulling data from various sources.

Supports:
- REST APIs
- CSV files
- SQL databases
"""
import os
import pandas as pd
import requests
from typing import Optional, Dict, Any, List
from sqlalchemy import create_engine, text
from sqlalchemy.engine import Engine
import logging
from pathlib import Path

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


class DataExtractor:
    """Base class for data extraction"""

    def __init__(self, config: Optional[Dict[str, Any]] = None):
        self.config = config or {}

    def extract(self) -> pd.DataFrame:
        """Extract data and return as DataFrame"""
        raise NotImplementedError


class APIExtractor(DataExtractor):
    """Extract data from REST API"""

    def __init__(
        self,
        base_url: str,
        headers: Optional[Dict[str, str]] = None,
        auth: Optional[tuple] = None,
        timeout: int = 30
    ):
        super().__init__()
        self.base_url = base_url.rstrip('/')
        self.headers = headers or {}
        self.auth = auth
        self.timeout = timeout
        self.session = requests.Session()

        if auth:
            self.session.auth = auth

    def extract(
        self,
        endpoint: str,
        params: Optional[Dict[str, Any]] = None,
        method: str = 'GET'
    ) -> pd.DataFrame:
        """
        Extract data from API endpoint

        Args:
            endpoint: API endpoint path
            params: Query parameters
            method: HTTP method

        Returns:
            DataFrame with API response data
        """
        url = f"{self.base_url}/{endpoint.lstrip('/')}"
        logger.info(f"Extracting data from: {url}")

        try:
            if method.upper() == 'GET':
                response = self.session.get(
                    url,
                    params=params,
                    headers=self.headers,
                    timeout=self.timeout
                )
            elif method.upper() == 'POST':
                response = self.session.post(
                    url,
                    json=params,
                    headers=self.headers,
                    timeout=self.timeout
                )
            else:
                raise ValueError(f"Unsupported method: {method}")

            response.raise_for_status()

            data = response.json()

            # Handle different response structures
            if isinstance(data, list):
                df = pd.DataFrame(data)
            elif isinstance(data, dict):
                # Check for common pagination keys
                if 'data' in data:
                    df = pd.DataFrame(data['data'])
                elif 'results' in data:
                    df = pd.DataFrame(data['results'])
                else:
                    df = pd.DataFrame([data])
            else:
                raise ValueError(f"Unexpected response type: {type(data)}")

            logger.info(f"Extracted {len(df)} records from API")
            return df

        except requests.exceptions.RequestException as e:
            logger.error(f"API request failed: {e}")
            raise

    def extract_paginated(
        self,
        endpoint: str,
        params: Optional[Dict[str, Any]] = None,
        page_param: str = 'page',
        limit_param: str = 'limit',
        page_size: int = 1000,
        max_pages: Optional[int] = None
    ) -> pd.DataFrame:
        """
        Extract data from paginated API endpoint

        Args:
            endpoint: API endpoint path
            params: Base query parameters
            page_param: Name of page parameter
            limit_param: Name of limit parameter
            page_size: Records per page
            max_pages: Maximum pages to fetch (None for all)

        Returns:
            Combined DataFrame from all pages
        """
        all_data = []
        page = 1

        params = params or {}
        params[limit_param] = page_size

        while True:
            params[page_param] = page

            df = self.extract(endpoint, params=params)
            all_data.append(df)

            if len(df) < page_size:
                # Last page
                break

            if max_pages and page >= max_pages:
                break

            page += 1

        combined_df = pd.concat(all_data, ignore_index=True)
        logger.info(f"Extracted {len(combined_df)} total records from {page} pages")

        return combined_df


class CSVExtractor(DataExtractor):
    """Extract data from CSV files"""

    def __init__(self, base_path: str):
        super().__init__()
        self.base_path = Path(base_path)

    def extract(
        self,
        filename: Optional[str] = None,
        pattern: Optional[str] = None,
        **read_csv_kwargs
    ) -> pd.DataFrame:
        """
        Extract data from CSV file(s)

        Args:
            filename: Specific file to read
            pattern: Glob pattern for multiple files
            **read_csv_kwargs: Arguments passed to pd.read_csv

        Returns:
            DataFrame with CSV data
        """
        if filename:
            file_path = self.base_path / filename
            logger.info(f"Extracting data from: {file_path}")

            if not file_path.exists():
                raise FileNotFoundError(f"File not found: {file_path}")

            df = pd.read_csv(file_path, **read_csv_kwargs)
            logger.info(f"Extracted {len(df)} records from CSV")

            return df

        elif pattern:
            files = list(self.base_path.glob(pattern))

            if not files:
                raise FileNotFoundError(f"No files found matching pattern: {pattern}")

            logger.info(f"Found {len(files)} files matching pattern")

            dfs = []
            for file_path in files:
                logger.info(f"Reading: {file_path}")
                df = pd.read_csv(file_path, **read_csv_kwargs)
                dfs.append(df)

            combined_df = pd.concat(dfs, ignore_index=True)
            logger.info(f"Extracted {len(combined_df)} total records from {len(files)} files")

            return combined_df

        else:
            raise ValueError("Must provide either filename or pattern")


class DatabaseExtractor(DataExtractor):
    """Extract data from SQL database"""

    def __init__(self, connection_string: str):
        super().__init__()
        self.connection_string = connection_string
        self.engine: Optional[Engine] = None

    def _get_engine(self) -> Engine:
        """Get or create database engine"""
        if self.engine is None:
            self.engine = create_engine(self.connection_string)
        return self.engine

    def extract(
        self,
        query: str,
        params: Optional[Dict[str, Any]] = None,
        chunksize: Optional[int] = None
    ) -> pd.DataFrame:
        """
        Extract data using SQL query

        Args:
            query: SQL query string
            params: Query parameters
            chunksize: If specified, return iterator

        Returns:
            DataFrame with query results
        """
        engine = self._get_engine()
        logger.info(f"Executing query: {query[:100]}...")

        try:
            df = pd.read_sql(
                sql=text(query),
                con=engine,
                params=params,
                chunksize=chunksize
            )

            if chunksize:
                # Concatenate chunks
                df = pd.concat(df, ignore_index=True)

            logger.info(f"Extracted {len(df)} records from database")
            return df

        except Exception as e:
            logger.error(f"Database query failed: {e}")
            raise

    def extract_table(
        self,
        table_name: str,
        schema: Optional[str] = None,
        columns: Optional[List[str]] = None,
        where: Optional[str] = None,
        limit: Optional[int] = None
    ) -> pd.DataFrame:
        """
        Extract data from a table

        Args:
            table_name: Name of table
            schema: Schema name
            columns: Columns to select
            where: WHERE clause
            limit: LIMIT value

        Returns:
            DataFrame with table data
        """
        qualified_name = f"{schema}.{table_name}" if schema else table_name
        cols = ", ".join(columns) if columns else "*"

        query = f"SELECT {cols} FROM {qualified_name}"

        if where:
            query += f" WHERE {where}"

        if limit:
            query += f" LIMIT {limit}"

        return self.extract(query)

    def close(self):
        """Close database connection"""
        if self.engine:
            self.engine.dispose()
            self.engine = None


def extract_api_data(
    endpoint: str,
    base_url: Optional[str] = None,
    headers: Optional[Dict[str, str]] = None,
    auth: Optional[tuple] = None,
    conn_id: Optional[str] = None
) -> pd.DataFrame:
    """
    Convenience function to extract data from API

    Args:
        endpoint: API endpoint
        base_url: Base URL (or uses Airflow connection)
        headers: Request headers
        auth: Authentication tuple
        conn_id: Airflow connection ID

    Returns:
        DataFrame with API data
    """
    if conn_id:
        # Get connection from Airflow
        from airflow.hooks.base import BaseHook
        connection = BaseHook.get_connection(conn_id)
        base_url = connection.host
        if connection.login and connection.password:
            auth = (connection.login, connection.password)

    if not base_url:
        raise ValueError("Must provide base_url or conn_id")

    extractor = APIExtractor(base_url=base_url, headers=headers, auth=auth)
    return extractor.extract(endpoint)


def extract_csv_data(
    directory: str,
    filename: Optional[str] = None,
    pattern: Optional[str] = None,
    **kwargs
) -> pd.DataFrame:
    """
    Convenience function to extract data from CSV

    Args:
        directory: Directory containing CSV files
        filename: Specific filename
        pattern: Glob pattern
        **kwargs: Additional arguments for pd.read_csv

    Returns:
        DataFrame with CSV data
    """
    extractor = CSVExtractor(base_path=directory)
    return extractor.extract(filename=filename, pattern=pattern, **kwargs)


def extract_db_data(
    query: str,
    connection_string: Optional[str] = None,
    conn_id: Optional[str] = None,
    **kwargs
) -> pd.DataFrame:
    """
    Convenience function to extract data from database

    Args:
        query: SQL query
        connection_string: Database connection string
        conn_id: Airflow connection ID
        **kwargs: Additional arguments

    Returns:
        DataFrame with query results
    """
    if conn_id:
        from airflow.hooks.base import BaseHook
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

    extractor = DatabaseExtractor(connection_string=connection_string)
    return extractor.extract(query, **kwargs)

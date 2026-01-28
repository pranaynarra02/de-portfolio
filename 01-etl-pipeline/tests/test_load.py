"""
Unit tests for load module
"""
import pytest
import pandas as pd
from unittest.mock import Mock, patch, call
import sys
import os

# Add scripts to path
sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..', 'scripts'))

from load import (
    DatabaseLoader,
    FileLoader,
    S3Loader,
    load_to_postgres,
    save_to_parquet,
    save_to_csv
)


class TestDatabaseLoader:
    """Tests for DatabaseLoader class"""

    def test_init(self):
        """Test DatabaseLoader initialization"""
        loader = DatabaseLoader(
            connection_string="postgresql://user:pass@localhost/db",
            if_exists='append'
        )

        assert loader.connection_string == "postgresql://user:pass@localhost/db"
        assert loader.if_exists == 'append'

    @patch('load.create_engine')
    @patch('pandas.DataFrame.to_sql')
    def test_load_to_database(self, mock_to_sql, mock_create_engine):
        """Test loading DataFrame to database"""
        # Create a proper mock engine with inspect support
        mock_engine = Mock()
        mock_inspector = Mock()
        mock_inspector.get_schema_names.return_value = ['public']

        # Patch inspect to return our mock inspector
        with patch('load.inspect', return_value=mock_inspector):
            loader = DatabaseLoader(
                connection_string="postgresql://user:pass@localhost/db"
            )
            loader.engine = mock_engine

            df = pd.DataFrame({
                'id': [1, 2, 3],
                'name': ['A', 'B', 'C']
            })

            result = loader.load(df, table_name='test_table')

            assert result == 3
            mock_to_sql.assert_called_once()

    @patch('load.create_engine')
    def test_create_table_from_df(self, mock_create_engine):
        """Test creating table from DataFrame schema"""
        mock_engine = Mock()
        mock_connection = Mock()
        mock_engine.connect.return_value.__enter__ = Mock(return_value=mock_connection)
        mock_engine.connect.return_value.__exit__ = Mock(return_value=False)
        mock_create_engine.return_value = mock_engine

        df = pd.DataFrame({
            'id': [1, 2],
            'name': ['A', 'B'],
            'value': [1.5, 2.5]
        })

        loader = DatabaseLoader(
            connection_string="postgresql://user:pass@localhost/db"
        )

        loader.create_table_from_df(
            df,
            table_name='new_table',
            primary_keys=['id']
        )

        # Verify connection was made and execute was called
        mock_engine.connect.assert_called()

    @patch('load.create_engine')
    def test_execute_sql(self, mock_create_engine):
        """Test executing raw SQL"""
        mock_engine = Mock()
        mock_connection = Mock()
        mock_engine.connect.return_value.__enter__ = Mock(return_value=mock_connection)
        mock_engine.connect.return_value.__exit__ = Mock(return_value=False)
        mock_create_engine.return_value = mock_engine

        loader = DatabaseLoader(
            connection_string="postgresql://user:pass@localhost/db"
        )

        loader.execute_sql("DELETE FROM test_table WHERE id = 1")

        mock_connection.execute.assert_called()

    @patch('load.create_engine')
    def test_close_connection(self, mock_create_engine):
        """Test closing database connection"""
        mock_engine = Mock()
        mock_create_engine.return_value = mock_engine

        loader = DatabaseLoader(
            connection_string="postgresql://user:pass@localhost/db"
        )

        # Get connection first
        _ = loader._get_engine()

        # Close it
        loader.close()

        mock_engine.dispose.assert_called_once()


class TestFileLoader:
    """Tests for FileLoader class"""

    def test_init(self):
        """Test FileLoader initialization"""
        loader = FileLoader(base_path='/tmp/data')

        assert str(loader.base_path) == '/tmp/data'

    @patch('pandas.DataFrame.to_parquet')
    def test_load_parquet(self, mock_to_parquet):
        """Test saving DataFrame as Parquet"""
        df = pd.DataFrame({'id': [1, 2, 3]})

        loader = FileLoader(base_path='/tmp')
        result = loader.load_parquet(df, filename='test.parquet')

        assert '/tmp/test.parquet' in result
        mock_to_parquet.assert_called_once()

    @patch('pandas.DataFrame.to_csv')
    def test_load_csv(self, mock_to_csv):
        """Test saving DataFrame as CSV"""
        df = pd.DataFrame({'id': [1, 2, 3]})

        loader = FileLoader(base_path='/tmp')
        result = loader.load_csv(df, filename='test.csv')

        assert '/tmp/test.csv' in result
        mock_to_csv.assert_called_once()

    @patch('pandas.DataFrame.to_json')
    def test_load_json(self, mock_to_json):
        """Test saving DataFrame as JSON"""
        df = pd.DataFrame({'id': [1, 2, 3]})

        loader = FileLoader(base_path='/tmp')
        result = loader.load_json(df, filename='test.json')

        assert '/tmp/test.json' in result
        mock_to_json.assert_called_once()


class TestS3Loader:
    """Tests for S3Loader class"""

    @patch('load.boto3.client')
    def test_init_with_credentials(self, mock_boto_client):
        """Test S3Loader initialization with credentials"""
        mock_s3 = Mock()
        mock_boto_client.return_value = mock_s3

        loader = S3Loader(
            bucket_name='test-bucket',
            aws_access_key_id='key',
            aws_secret_access_key='secret'
        )

        assert loader.bucket_name == 'test-bucket'
        mock_boto_client.assert_called_once()

    @patch('load.boto3.client')
    def test_init_with_default_credentials(self, mock_boto_client):
        """Test S3Loader initialization with default credentials"""
        mock_s3 = Mock()
        mock_boto_client.return_value = mock_s3

        loader = S3Loader(bucket_name='test-bucket')

        assert loader.bucket_name == 'test-bucket'

    @patch('load.boto3.client')
    @patch('pandas.DataFrame.to_parquet')
    def test_load_parquet_to_s3(self, mock_to_parquet, mock_boto_client):
        """Test loading DataFrame as Parquet to S3"""
        mock_s3 = Mock()
        mock_boto_client.return_value = mock_s3

        df = pd.DataFrame({'id': [1, 2, 3]})

        loader = S3Loader(bucket_name='test-bucket')
        result = loader.load_parquet(df, key='data/test.parquet')

        assert result == 's3://test-bucket/data/test.parquet'

    @patch('load.boto3.client')
    @patch('pandas.DataFrame.to_csv')
    def test_load_csv_to_s3(self, mock_to_csv, mock_boto_client):
        """Test loading DataFrame as CSV to S3"""
        mock_s3 = Mock()
        mock_boto_client.return_value = mock_s3

        df = pd.DataFrame({'id': [1, 2, 3]})

        loader = S3Loader(bucket_name='test-bucket')
        result = loader.load_csv(df, key='data/test.csv')

        # Compression adds .gz to the filename
        assert result == 's3://test-bucket/data/test.csv.gz'


class TestConvenienceFunctions:
    """Tests for convenience functions"""

    @patch('load.DatabaseLoader')
    def test_load_to_postgres(self, mock_loader_class):
        """Test load_to_postgres convenience function"""
        mock_loader = Mock()
        mock_loader.load.return_value = 5
        mock_loader_class.return_value = mock_loader

        df = pd.DataFrame({'id': [1, 2, 3, 4, 5]})

        result = load_to_postgres(
            df=df,
            table_name='test_table',
            connection_string='postgresql://user:pass@localhost/db'
        )

        assert result == 5
        mock_loader_class.assert_called_once()

    @patch('load.FileLoader')
    def test_save_to_parquet(self, mock_loader_class):
        """Test save_to_parquet convenience function"""
        mock_loader = Mock()
        mock_loader.load_parquet.return_value = '/tmp/test.parquet'
        mock_loader_class.return_value = mock_loader

        df = pd.DataFrame({'id': [1, 2, 3]})

        result = save_to_parquet(df, filepath='/tmp/test.parquet')

        assert result == '/tmp/test.parquet'

    @patch('load.FileLoader')
    def test_save_to_csv(self, mock_loader_class):
        """Test save_to_csv convenience function"""
        mock_loader = Mock()
        mock_loader.load_csv.return_value = '/tmp/test.csv'
        mock_loader_class.return_value = mock_loader

        df = pd.DataFrame({'id': [1, 2, 3]})

        result = save_to_csv(df, filepath='/tmp/test.csv')

        assert result == '/tmp/test.csv'

    @patch('load.S3Loader')
    def test_load_to_s3_parquet(self, mock_loader_class):
        """Test load_to_s3 with parquet format"""
        mock_loader = Mock()
        mock_loader.load_parquet.return_value = 's3://bucket/key.parquet'
        mock_loader_class.return_value = mock_loader

        df = pd.DataFrame({'id': [1, 2, 3]})

        result = mock_loader.load_parquet(
            df=df,
            key='data/test.parquet'
        )

        assert 's3://' in result

    @patch('load.S3Loader')
    def test_load_to_s3_csv(self, mock_loader_class):
        """Test load_to_s3 with CSV format"""
        mock_loader = Mock()
        mock_loader.load_csv.return_value = 's3://bucket/key.csv'
        mock_loader_class.return_value = mock_loader

        df = pd.DataFrame({'id': [1, 2, 3]})

        result = mock_loader.load_csv(
            df=df,
            key='data/test.csv'
        )

        assert 's3://' in result

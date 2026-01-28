"""
Unit tests for extract module
"""
import pytest
import pandas as pd
from unittest.mock import Mock, patch, MagicMock
import sys
import os
from pathlib import Path

# Add scripts to path
sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..', 'scripts'))

from extract import (
    APIExtractor,
    CSVExtractor,
    DatabaseExtractor,
    extract_api_data,
    extract_csv_data,
    extract_db_data
)


class TestAPIExtractor:
    """Tests for APIExtractor class"""

    def test_init(self):
        """Test APIExtractor initialization"""
        extractor = APIExtractor(
            base_url="https://api.example.com",
            headers={"Authorization": "Bearer token"}
        )

        assert extractor.base_url == "https://api.example.com"
        assert extractor.headers == {"Authorization": "Bearer token"}

    @patch('extract.requests.Session')
    def test_extract_list_response(self, mock_session):
        """Test extraction with list response"""
        mock_response = Mock()
        mock_response.json.return_value = [
            {"id": 1, "name": "Item 1"},
            {"id": 2, "name": "Item 2"}
        ]
        mock_response.raise_for_status = Mock()

        mock_session.return_value.get.return_value = mock_response

        extractor = APIExtractor(base_url="https://api.example.com")
        result = extractor.extract("/items")

        assert isinstance(result, pd.DataFrame)
        assert len(result) == 2
        assert list(result.columns) == ["id", "name"]

    @patch('extract.requests.Session')
    def test_extract_dict_response_with_data_key(self, mock_session):
        """Test extraction with dict response containing 'data' key"""
        mock_response = Mock()
        mock_response.json.return_value = {
            "data": [{"id": 1, "name": "Item 1"}],
            "total": 1
        }
        mock_response.raise_for_status = Mock()

        mock_session.return_value.get.return_value = mock_response

        extractor = APIExtractor(base_url="https://api.example.com")
        result = extractor.extract("/items")

        assert isinstance(result, pd.DataFrame)
        assert len(result) == 1

    @patch('extract.requests.Session')
    def test_extract_with_params(self, mock_session):
        """Test extraction with query parameters"""
        mock_response = Mock()
        mock_response.json.return_value = []
        mock_response.raise_for_status = Mock()

        mock_session.return_value.get.return_value = mock_response

        extractor = APIExtractor(base_url="https://api.example.com")
        result = extractor.extract("/items", params={"date": "2024-01-01"})

        mock_session.return_value.get.assert_called_once()
        call_kwargs = mock_session.return_value.get.call_args[1]
        assert call_kwargs['params'] == {"date": "2024-01-01"}


class TestCSVExtractor:
    """Tests for CSVExtractor class"""

    def test_init(self):
        """Test CSVExtractor initialization"""
        extractor = CSVExtractor(base_path="/data")
        assert str(extractor.base_path) == "/data"

    @patch('pandas.read_csv')
    def test_extract_single_file(self, mock_read_csv):
        """Test extraction from single CSV file"""
        mock_read_csv.return_value = pd.DataFrame({
            "id": [1, 2, 3],
            "name": ["A", "B", "C"]
        })

        # Mock Path.exists() to return True
        with patch.object(Path, 'exists', return_value=True):
            extractor = CSVExtractor(base_path="/data")
            result = extractor.extract(filename="test.csv")

        assert len(result) == 3
        mock_read_csv.assert_called_once()

    @patch('pandas.read_csv')
    @patch('pathlib.Path.glob')
    def test_extract_with_pattern(self, mock_glob, mock_read_csv):
        """Test extraction using file pattern"""
        mock_glob.return_value = [
            Mock(path="/data/file1.csv"),
            Mock(path="/data/file2.csv")
        ]

        mock_read_csv.side_effect = [
            pd.DataFrame({"id": [1, 2]}),
            pd.DataFrame({"id": [3, 4]})
        ]

        extractor = CSVExtractor(base_path="/data")
        result = extractor.extract(pattern="*.csv")

        assert len(result) == 4

    def test_extract_file_not_found(self):
        """Test extraction with non-existent file"""
        extractor = CSVExtractor(base_path="/nonexistent")

        with pytest.raises(FileNotFoundError):
            extractor.extract(filename="missing.csv")


class TestDatabaseExtractor:
    """Tests for DatabaseExtractor class"""

    def test_init(self):
        """Test DatabaseExtractor initialization"""
        extractor = DatabaseExtractor(
            connection_string="postgresql://user:pass@localhost/db"
        )

        assert extractor.connection_string == "postgresql://user:pass@localhost/db"

    @patch('extract.create_engine')
    @patch('pandas.read_sql')
    def test_extract_with_query(self, mock_read_sql, mock_create_engine):
        """Test extraction with SQL query"""
        mock_engine = Mock()
        mock_create_engine.return_value = mock_engine

        mock_read_sql.return_value = pd.DataFrame({
            "id": [1, 2, 3],
            "value": [100, 200, 300]
        })

        extractor = DatabaseExtractor(
            connection_string="postgresql://user:pass@localhost/db"
        )
        result = extractor.extract("SELECT * FROM table")

        assert len(result) == 3
        mock_read_sql.assert_called_once()

    @patch('extract.create_engine')
    @patch('pandas.read_sql')
    def test_extract_table(self, mock_read_sql, mock_create_engine):
        """Test extraction from table"""
        mock_engine = Mock()
        mock_create_engine.return_value = mock_engine

        mock_read_sql.return_value = pd.DataFrame({"col1": [1, 2]})

        extractor = DatabaseExtractor(
            connection_string="postgresql://user:pass@localhost/db"
        )
        result = extractor.extract_table(
            table_name="test_table",
            columns=["col1"],
            where="col1 > 0",
            limit=100
        )

        assert "col1" in result.columns
        assert len(result) == 2


class TestConvenienceFunctions:
    """Tests for convenience functions"""

    @patch('extract.APIExtractor')
    def test_extract_api_data(self, mock_extractor_class):
        """Test extract_api_data convenience function"""
        mock_extractor = Mock()
        mock_extractor.extract.return_value = pd.DataFrame({"id": [1]})
        mock_extractor_class.return_value = mock_extractor

        result = extract_api_data(
            endpoint="/test",
            base_url="https://api.example.com"
        )

        assert isinstance(result, pd.DataFrame)
        mock_extractor_class.assert_called_once()

    @patch('extract.CSVExtractor')
    def test_extract_csv_data(self, mock_extractor_class):
        """Test extract_csv_data convenience function"""
        mock_extractor = Mock()
        mock_extractor.extract.return_value = pd.DataFrame({"id": [1]})
        mock_extractor_class.return_value = mock_extractor

        result = extract_csv_data(directory="/data", filename="test.csv")

        assert isinstance(result, pd.DataFrame)

    @patch('extract.DatabaseExtractor')
    def test_extract_db_data(self, mock_extractor_class):
        """Test extract_db_data convenience function"""
        mock_extractor = Mock()
        mock_extractor.extract.return_value = pd.DataFrame({"id": [1]})
        mock_extractor_class.return_value = mock_extractor

        result = extract_db_data(
            query="SELECT * FROM table",
            connection_string="postgresql://user:pass@localhost/db"
        )

        assert isinstance(result, pd.DataFrame)

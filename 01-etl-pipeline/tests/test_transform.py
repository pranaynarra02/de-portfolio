"""
Unit tests for transform module
"""
import pytest
import pandas as pd
import numpy as np
from datetime import datetime
import sys
import os

# Add scripts to path
sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..', 'scripts'))

from transform import (
    clean_sales_data,
    calculate_revenue,
    calculate_profit_margin,
    aggregate_sales,
    calculate_kpis,
    create_date_dimension
)


class TestCleanSalesData:
    """Tests for data cleaning functions"""

    def test_remove_duplicates(self):
        """Test duplicate removal"""
        df = pd.DataFrame({
            'order_id': [1, 1, 2, 3],
            'value': [100, 100, 200, 300]
        })

        result = clean_sales_data(df, remove_duplicates=True, handle_nulls='none')

        assert len(result) == 3
        assert result['order_id'].tolist() == [1, 2, 3]

    def test_handle_nulls_mean(self):
        """Test null handling with mean"""
        df = pd.DataFrame({
            'value': [1, 2, np.nan, 4, 5]
        })

        result = clean_sales_data(df, handle_nulls='mean', standardize_columns=False)

        assert result['value'].isna().sum() == 0
        assert result['value'].iloc[2] == pytest.approx(3.0)

    def test_handle_nulls_drop(self):
        """Test null handling with drop"""
        df = pd.DataFrame({
            'order_id': [1, 2, 3],
            'value': [100, np.nan, 300]
        })

        result = clean_sales_data(df, handle_nulls='drop', standardize_columns=False)

        assert len(result) == 2
        assert result['value'].isna().sum() == 0

    def test_standardize_columns(self):
        """Test column name standardization"""
        df = pd.DataFrame({
            'Order ID': [1, 2],
            'Customer Name': ['A', 'B']
        })

        result = clean_sales_data(df, handle_nulls='none', standardize_columns=True)

        assert 'order_id' in result.columns
        assert 'customer_name' in result.columns

    def test_date_standardization(self):
        """Test date column standardization"""
        df = pd.DataFrame({
            'order_date': ['2024-01-01', '2024-01-02', 'invalid'],
            'value': [1, 2, 3]
        })

        result = clean_sales_data(
            df,
            handle_nulls='none',
            standardize_columns=False,
            date_columns=['order_date']
        )

        assert pd.api.types.is_datetime64_any_dtype(result['order_date'])
        # Note: Invalid dates get converted to NaT, and rows with null key dates may be removed
        # The function drops rows where all key columns are null
        assert len(result) >= 2  # At least the valid dates remain


class TestCalculateRevenue:
    """Tests for revenue calculation"""

    def test_basic_revenue(self):
        """Test basic revenue calculation"""
        df = pd.DataFrame({
            'quantity': [2, 3, 1],
            'unit_price': [10.0, 20.0, 50.0],
            'discount': [0, 10, 20]
        })

        result = calculate_revenue(df)

        assert result['revenue'].iloc[0] == 20.0  # 2 * 10 * 1.0
        assert result['revenue'].iloc[1] == 54.0  # 3 * 20 * 0.9
        assert result['revenue'].iloc[2] == 40.0  # 1 * 50 * 0.8

    def test_revenue_with_null_discount(self):
        """Test revenue calculation with null discount"""
        df = pd.DataFrame({
            'quantity': [5],
            'unit_price': [10.0],
            'discount': [np.nan]
        })

        result = calculate_revenue(df)

        # Null discount should be treated as 0
        assert result['revenue'].iloc[0] == 50.0


class TestCalculateProfitMargin:
    """Tests for profit margin calculation"""

    def test_basic_profit_margin(self):
        """Test basic profit margin calculation"""
        df = pd.DataFrame({
            'revenue': [100, 200],
            'cost': [60, 150]
        })

        result = calculate_profit_margin(df)

        assert result['profit_margin'].iloc[0] == 40.0  # (100-60)/100*100
        assert result['profit_margin'].iloc[1] == 25.0  # (200-150)/200*100


class TestAggregateSales:
    """Tests for sales aggregation"""

    def test_basic_aggregation(self):
        """Test basic aggregation"""
        df = pd.DataFrame({
            'date': pd.to_datetime(['2024-01-01', '2024-01-01', '2024-01-02']),
            'category': ['A', 'A', 'B'],
            'revenue': [100, 200, 300],
            'quantity': [1, 2, 3]
        })

        result = aggregate_sales(
            df,
            group_by=['date', 'category'],
            aggregations={'revenue': 'sum', 'quantity': 'sum'}
        )

        assert len(result) == 2
        # Check aggregation values
        assert result[result['category'] == 'A']['revenue'].iloc[0] == 300
        assert result[result['category'] == 'B']['revenue'].iloc[0] == 300

    def test_aggregation_with_date_column(self):
        """Test aggregation with date column processing"""
        df = pd.DataFrame({
            'order_date': pd.to_datetime(['2024-01-15', '2024-02-20']),
            'revenue': [100, 200]
        })

        result = aggregate_sales(
            df,
            group_by=['year', 'month'],
            aggregations={'revenue': 'sum'},
            date_column='order_date'
        )

        assert 'year' in result.columns
        assert 'month' in result.columns
        assert len(result) == 2


class TestCalculateKPIs:
    """Tests for KPI calculation"""

    def test_total_revenue_kpi(self):
        """Test total revenue KPI"""
        df = pd.DataFrame({
            'revenue': [100, 200, 300]
        })

        result = calculate_kpis(df, kpis=['total_revenue'])

        assert 'total_revenue' in result.columns
        assert result['total_revenue'].iloc[0] == 600

    def test_average_order_value_kpi(self):
        """Test average order value KPI"""
        df = pd.DataFrame({
            'order_id': [1, 1, 2, 2, 3],
            'revenue': [100, 50, 200, 100, 300]
        })

        result = calculate_kpis(df, kpis=['average_order_value'])

        assert 'average_order_value' in result.columns
        # Order 1: 150, Order 2: 300, Order 3: 300, Average: 250
        assert result['average_order_value'].iloc[0] == pytest.approx(250.0)

    def test_customer_lifetime_value_kpi(self):
        """Test customer lifetime value KPI"""
        df = pd.DataFrame({
            'customer_id': [1, 1, 2, 2, 2],
            'revenue': [100, 200, 50, 100, 150]
        })

        result = calculate_kpis(df, kpis=['customer_lifetime_value'])

        assert 'customer_lifetime_value' in result.columns
        # Customer 1: 300, Customer 2: 300, Average: 300
        assert result['customer_lifetime_value'].iloc[0] == pytest.approx(300.0)

    def test_repeat_rate_kpi(self):
        """Test repeat customer rate KPI"""
        df = pd.DataFrame({
            'customer_id': [1, 2, 2, 3, 3, 3],
            'order_id': [1, 2, 3, 4, 5, 6]
        })

        result = calculate_kpis(df, kpis=['repeat_rate'])

        assert 'repeat_rate' in result.columns
        # Customer 1: 1 order, Customer 2: 2 orders, Customer 3: 3 orders
        # 2 out of 3 are repeat customers = 66.67%
        assert result['repeat_rate'].iloc[0] == pytest.approx(66.67, rel=0.01)


class TestCreateDateDimension:
    """Tests for date dimension creation"""

    def test_create_date_dimension(self):
        """Test date dimension table creation"""
        result = create_date_dimension(
            start_date='2024-01-01',
            end_date='2024-01-31'
        )

        assert len(result) == 31
        assert 'date' in result.columns
        assert 'date_key' in result.columns
        assert 'year' in result.columns
        assert 'month' in result.columns
        assert 'quarter' in result.columns
        assert 'day_of_week' in result.columns
        assert 'is_weekend' in result.columns

    def test_date_key_format(self):
        """Test date key format is YYYYMMDD"""
        result = create_date_dimension(
            start_date='2024-01-15',
            end_date='2024-01-15'
        )

        assert result['date_key'].iloc[0] == 20240115

    def test_weekend_detection(self):
        """Test weekend detection"""
        result = create_date_dimension(
            start_date='2024-01-01',  # Monday
            end_date='2024-01-07'     # Sunday
        )

        # 2024-01-06 and 2024-01-07 are Saturday and Sunday
        assert result['is_weekend'].sum() == 2


class TestDataQualityHelpers:
    """Tests for data quality helper functions in transform module"""

    def test_standardize_categories(self):
        """Test category standardization"""
        from transform import standardize_categories

        df = pd.DataFrame({
            'category': ['Electronics', '  clothing ', 'FOOTWEAR', 'Home & Garden']
        })

        result = standardize_categories(df, 'category')

        assert result['category'].iloc[0] == 'electronics'
        assert result['category'].iloc[1] == 'clothing'
        assert result['category'].iloc[2] == 'footwear'
        assert result['category'].iloc[3] == 'home_&_garden'

    def test_standardize_categories_with_mapping(self):
        """Test category standardization with custom mapping"""
        from transform import standardize_categories

        df = pd.DataFrame({
            'category': ['Tech', 'Clothes', 'Tech']
        })

        mapping = {'Tech': 'Electronics', 'Clothes': 'Apparel'}
        result = standardize_categories(df, 'category', mapping=mapping)

        assert result[result['category'] == 'electronics'].shape[0] == 2
        assert result[result['category'] == 'apparel'].shape[0] == 1

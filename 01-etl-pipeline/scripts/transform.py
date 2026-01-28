"""
Transform module for data cleaning, enrichment, and business logic.

Provides functions for:
- Data cleaning and validation
- Business logic application
- Aggregations and KPI calculations
- Dimensional modeling
"""
import pandas as pd
import numpy as np
from datetime import datetime, timedelta
from typing import Dict, List, Optional, Callable, Any
import logging
from functools import reduce

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


# ============================================================================
# Data Cleaning Functions
# ============================================================================

def clean_sales_data(
    df: pd.DataFrame,
    remove_duplicates: bool = True,
    handle_nulls: str = 'mean',  # 'mean', 'median', 'drop', 'fill'
    standardize_columns: bool = True,
    date_columns: Optional[List[str]] = None,
    numeric_columns: Optional[List[str]] = None
) -> pd.DataFrame:
    """
    Clean sales data by handling common data quality issues

    Args:
        df: Input DataFrame
        remove_duplicates: Whether to remove duplicate rows
        handle_nulls: How to handle null values
        standardize_columns: Whether to standardize column names
        date_columns: List of date column names
        numeric_columns: List of numeric column names

    Returns:
        Cleaned DataFrame
    """
    df = df.copy()

    # Standardize column names
    if standardize_columns:
        df.columns = [col.lower().replace(' ', '_') for col in df.columns]
        logger.info("Standardized column names")

    # Remove duplicates
    if remove_duplicates:
        initial_count = len(df)
        df = df.drop_duplicates()
        duplicates_removed = initial_count - len(df)
        if duplicates_removed > 0:
            logger.info(f"Removed {duplicates_removed} duplicate rows")

    # Handle null values
    if handle_nulls != 'none':
        df = _handle_null_values(df, method=handle_nulls)

    # Standardize date columns
    if date_columns:
        for col in date_columns:
            if col in df.columns:
                df[col] = pd.to_datetime(df[col], errors='coerce')
                null_count = df[col].isna().sum()
                if null_count > 0:
                    logger.warning(f"{null_count} null dates in {col} after conversion")

    # Clean numeric columns
    if numeric_columns:
        for col in numeric_columns:
            if col in df.columns:
                df[col] = pd.to_numeric(df[col], errors='coerce')

    # Remove rows where all key columns are null
    key_cols = ['order_id', 'customer_id', 'product_id', 'date', 'order_date']
    existing_key_cols = [col for col in key_cols if col in df.columns]

    if existing_key_cols:
        before_count = len(df)
        df = df.dropna(subset=existing_key_cols, how='all')
        removed = before_count - len(df)
        if removed > 0:
            logger.info(f"Removed {removed} rows with null key values")

    logger.info(f"Data cleaning complete. Final shape: {df.shape}")
    return df


def _handle_null_values(df: pd.DataFrame, method: str) -> pd.DataFrame:
    """Handle null values based on specified method"""
    numeric_cols = df.select_dtypes(include=[np.number]).columns

    if method == 'mean':
        for col in numeric_cols:
            if df[col].isna().sum() > 0:
                mean_val = df[col].mean()
                df[col] = df[col].fillna(mean_val)
                logger.info(f"Filled {col} nulls with mean: {mean_val:.2f}")

    elif method == 'median':
        for col in numeric_cols:
            if df[col].isna().sum() > 0:
                median_val = df[col].median()
                df[col] = df[col].fillna(median_val)
                logger.info(f"Filled {col} nulls with median: {median_val:.2f}")

    elif method == 'drop':
        before_count = len(df)
        df = df.dropna()
        logger.info(f"Dropped {before_count - len(df)} rows with null values")

    elif method == 'fill':
        # Forward fill then backward fill
        df = df.fillna(method='ffill').fillna(method='bfill')
        logger.info("Applied forward and backward fill for nulls")

    return df


def standardize_categories(
    df: pd.DataFrame,
    category_column: str,
    mapping: Optional[Dict[str, str]] = None
) -> pd.DataFrame:
    """
    Standardize category values

    Args:
        df: Input DataFrame
        category_column: Name of category column
        mapping: Optional mapping dictionary

    Returns:
        DataFrame with standardized categories
    """
    df = df.copy()

    if category_column not in df.columns:
        logger.warning(f"Column {category_column} not found")
        return df

    # Apply mapping if provided
    if mapping:
        df[category_column] = df[category_column].map(mapping).fillna(df[category_column])

    # Standardize text: lowercase, strip, replace spaces
    df[category_column] = (
        df[category_column]
        .astype(str)
        .str.lower()
        .str.strip()
        .str.replace(r'\s+', '_', regex=True)
    )

    unique_count = df[category_column].nunique()
    logger.info(f"Standardized {category_column}. Unique values: {unique_count}")

    return df


# ============================================================================
# Business Logic Functions
# ============================================================================

def calculate_revenue(
    df: pd.DataFrame,
    quantity_col: str = 'quantity',
    unit_price_col: str = 'unit_price',
    discount_col: str = 'discount',
    output_col: str = 'revenue'
) -> pd.DataFrame:
    """
    Calculate revenue with discount applied

    Args:
        df: Input DataFrame
        quantity_col: Quantity column name
        unit_price_col: Unit price column name
        discount_col: Discount column name
        output_col: Output column name

    Returns:
        DataFrame with revenue column added
    """
    df = df.copy()

    # Calculate revenue: quantity * unit_price * (1 - discount)
    discount = df[discount_col].fillna(0) / 100 if discount_col in df.columns else 0
    df[output_col] = df[quantity_col] * df[unit_price_col] * (1 - discount)

    total_revenue = df[output_col].sum()
    logger.info(f"Calculated total revenue: ${total_revenue:,.2f}")

    return df


def calculate_profit_margin(
    df: pd.DataFrame,
    revenue_col: str = 'revenue',
    cost_col: str = 'cost',
    output_col: str = 'profit_margin'
) -> pd.DataFrame:
    """
    Calculate profit margin percentage

    Args:
        df: Input DataFrame
        revenue_col: Revenue column name
        cost_col: Cost column name
        output_col: Output column name

    Returns:
        DataFrame with profit margin column
    """
    df = df.copy()

    df[output_col] = (
        ((df[revenue_col] - df[cost_col]) / df[revenue_col] * 100)
        .round(2)
    )

    avg_margin = df[output_col].mean()
    logger.info(f"Average profit margin: {avg_margin:.2f}%")

    return df


def categorize_customer(
    df: pd.DataFrame,
    total_purchases_col: str = 'total_purchases'
) -> pd.DataFrame:
    """
    Categorize customers based on purchase behavior

    Segments:
    - VIP: Top 10% by purchases
    - High: 60-90th percentile
    - Medium: 30-60th percentile
    - Low: Bottom 30%

    Args:
        df: Input DataFrame
        total_purchases_col: Column with total purchases

    Returns:
        DataFrame with customer segment column
    """
    df = df.copy()

    percentiles = df[total_purchases_col].quantile([0.3, 0.6, 0.9]).values

    def assign_segment(value):
        if value >= percentiles[2]:
            return 'VIP'
        elif value >= percentiles[1]:
            return 'High'
        elif value >= percentiles[0]:
            return 'Medium'
        else:
            return 'Low'

    df['customer_segment'] = df[total_purchases_col].apply(assign_segment)

    segment_counts = df['customer_segment'].value_counts()
    logger.info(f"Customer segmentation:\n{segment_counts}")

    return df


# ============================================================================
# Aggregation Functions
# ============================================================================

def aggregate_sales(
    df: pd.DataFrame,
    group_by: List[str],
    aggregations: Dict[str, str],
    date_column: Optional[str] = None
) -> pd.DataFrame:
    """
    Aggregate sales data by specified dimensions

    Args:
        df: Input DataFrame
        group_by: Columns to group by
        aggregations: Dictionary of {column: aggregation}
        date_column: Optional date column for date truncation

    Returns:
        Aggregated DataFrame
    """
    df = df.copy()

    # Add date parts if date column specified
    if date_column and date_column in df.columns:
        df[date_column] = pd.to_datetime(df[date_column])
        df['year'] = df[date_column].dt.year
        df['month'] = df[date_column].dt.month
        df['quarter'] = df[date_column].dt.quarter
        df['day_of_week'] = df[date_column].dt.dayofweek

    # Group and aggregate
    grouped = df.groupby(group_by, as_index=False).agg(aggregations)

    # Flatten multi-level column names if aggregations have multiple functions
    if isinstance(grouped.columns, pd.MultiIndex):
        grouped.columns = ['_'.join(col).strip('_') for col in grouped.columns.values]

    logger.info(f"Aggregated {len(df)} rows to {len(grouped)} groups")
    return grouped


def create_time_series(
    df: pd.DataFrame,
    date_column: str,
    metric_columns: List[str],
    frequency: str = 'D'  # 'D', 'W', 'M', 'Q', 'Y'
) -> pd.DataFrame:
    """
    Create time series aggregations

    Args:
        df: Input DataFrame
        date_column: Date column name
        metric_columns: Metrics to aggregate
        frequency: Time frequency (D=daily, W=weekly, M=monthly)

    Returns:
        Time series DataFrame
    """
    df = df.copy()
    df[date_column] = pd.to_datetime(df[date_column])

    agg_dict = {col: 'sum' for col in metric_columns}

    time_series = df.set_index(date_column).resample(frequency).agg(agg_dict)
    time_series = time_series.reset_index()

    logger.info(f"Created {len(time_series)} period time series")
    return time_series


# ============================================================================
# KPI Calculation Functions
# ============================================================================

def calculate_kpis(
    df: pd.DataFrame,
    kpis: List[str],
    group_by: Optional[List[str]] = None
) -> pd.DataFrame:
    """
    Calculate various KPIs on the data

    Available KPIs:
    - total_revenue: Sum of revenue
    - average_order_value: Average revenue per order
    - customer_lifetime_value: Total revenue per customer
    - purchase_frequency: Average orders per customer
    - repeat_rate: Percentage of repeat customers
    - top_products: Best selling products

    Args:
        df: Input DataFrame
        kpis: List of KPIs to calculate
        group_by: Optional grouping columns

    Returns:
        DataFrame with calculated KPIs
    """
    df = df.copy()

    if 'total_revenue' in kpis and 'revenue' in df.columns:
        df['total_revenue'] = df['revenue'].sum()
        logger.info(f"Total Revenue: ${df['total_revenue'].iloc[0]:,.2f}")

    if 'average_order_value' in kpis and 'revenue' in df.columns:
        if 'order_id' in df.columns:
            aov = df.groupby('order_id')['revenue'].sum().mean()
            df['average_order_value'] = aov
            logger.info(f"Average Order Value: ${aov:.2f}")

    if 'customer_lifetime_value' in kpis:
        if 'customer_id' in df.columns and 'revenue' in df.columns:
            clv = df.groupby('customer_id')['revenue'].sum().mean()
            df['customer_lifetime_value'] = clv
            logger.info(f"Customer Lifetime Value: ${clv:.2f}")

    if 'purchase_frequency' in kpis:
        if 'customer_id' in df.columns and 'order_id' in df.columns:
            freq = df.groupby('customer_id')['order_id'].nunique().mean()
            df['purchase_frequency'] = freq
            logger.info(f"Purchase Frequency: {freq:.2f} orders/customer")

    if 'repeat_rate' in kpis:
        if 'customer_id' in df.columns and 'order_id' in df.columns:
            orders_per_customer = df.groupby('customer_id')['order_id'].nunique()
            repeat_rate = (orders_per_customer > 1).sum() / len(orders_per_customer) * 100
            df['repeat_rate'] = repeat_rate
            logger.info(f"Repeat Customer Rate: {repeat_rate:.1f}%")

    return df


def calculate_yoy_growth(
    df: pd.DataFrame,
    date_column: str,
    value_column: str
) -> pd.DataFrame:
    """
    Calculate year-over-year growth

    Args:
        df: Input DataFrame
        date_column: Date column
        value_column: Value column to calculate growth on

    Returns:
        DataFrame with YoY growth columns
    """
    df = df.copy()
    df[date_column] = pd.to_datetime(df[date_column])
    df['year'] = df[date_column].dt.year

    yearly = df.groupby('year')[value_column].sum().reset_index()
    yearly['yoy_growth'] = yearly[value_column].pct_change() * 100

    logger.info(f"Year-over-year growth calculated")
    return yearly


# ============================================================================
# Dimensional Modeling Functions
# ============================================================================

def create_fact_table(
    df: pd.DataFrame,
    fact_name: str,
    keys: List[str],
    measures: List[str]
) -> pd.DataFrame:
    """
    Create a fact table with foreign keys and measures

    Args:
        df: Input DataFrame
        fact_name: Name of fact table
        keys: Foreign key columns
        measures: Measure columns

    Returns:
        Fact table DataFrame
    """
    fact_cols = keys + measures
    fact_table = df[fact_cols].copy()

    # Remove any null foreign keys
    fact_table = fact_table.dropna(subset=keys)

    logger.info(f"Created {fact_name} fact table with {len(fact_table)} rows")
    return fact_table


def create_slowly_changing_dimension(
    current_df: pd.DataFrame,
    new_df: pd.DataFrame,
    key_column: str,
    type: int = 2  # Type 1 or Type 2
) -> pd.DataFrame:
    """
    Handle slowly changing dimensions

    Args:
        current_df: Current dimension data
        new_df: New dimension data
        key_column: Primary key column
        type: SCD type (1 or 2)

    Returns:
        Updated dimension DataFrame
    """
    if type == 1:
        # Type 1: Overwrite existing records
        merged = pd.concat([current_df, new_df]).drop_duplicates(
            subset=[key_column], keep='last'
        )
        logger.info(f"Applied SCD Type 1. {len(merged)} records.")
        return merged

    elif type == 2:
        # Type 2: Add new records with effective dates
        new_df['is_current'] = True
        new_df['effective_date'] = datetime.now()
        new_df['end_date'] = pd.NaT

        # Update current records
        current_keys = set(current_df[key_column])
        new_keys = set(new_df[key_column])

        updated_keys = current_keys.intersection(new_keys)
        for key in updated_keys:
            mask = current_df[key_column] == key
            current_df.loc[mask, 'is_current'] = False
            current_df.loc[mask, 'end_date'] = datetime.now()

        # Combine
        result = pd.concat([current_df, new_df], ignore_index=True)
        logger.info(f"Applied SCD Type 2. {len(result)} total records.")
        return result

    else:
        raise ValueError(f"Unsupported SCD type: {type}")


def create_date_dimension(
    start_date: str,
    end_date: str
) -> pd.DataFrame:
    """
    Create a comprehensive date dimension table

    Args:
        start_date: Start date (YYYY-MM-DD)
        end_date: End date (YYYY-MM-DD)

    Returns:
        Date dimension DataFrame
    """
    dates = pd.date_range(start=start_date, end=end_date, freq='D')

    dim_date = pd.DataFrame({'date': dates})

    # Date parts
    dim_date['date_key'] = dim_date['date'].dt.strftime('%Y%m%d').astype(int)
    dim_date['year'] = dim_date['date'].dt.year
    dim_date['month'] = dim_date['date'].dt.month
    dim_date['day'] = dim_date['date'].dt.day
    dim_date['quarter'] = dim_date['date'].dt.quarter
    dim_date['week'] = dim_date['date'].dt.isocalendar().week
    dim_date['day_of_week'] = dim_date['date'].dt.dayofweek
    dim_date['day_name'] = dim_date['date'].dt.day_name()
    dim_date['month_name'] = dim_date['date'].dt.month_name()

    # Flags
    dim_date['is_weekend'] = dim_date['day_of_week'].isin([5, 6])
    dim_date['is_month_start'] = dim_date['date'].dt.is_month_start
    dim_date['is_month_end'] = dim_date['date'].dt.is_month_end
    dim_date['is_quarter_start'] = dim_date['date'].dt.is_quarter_start
    dim_date['is_quarter_end'] = dim_date['date'].dt.is_quarter_end

    # Relative dates
    today = pd.Timestamp.now().normalize()
    dim_date['days_ago'] = (today - dim_date['date']).dt.days

    logger.info(f"Created date dimension with {len(dim_date)} days")
    return dim_date

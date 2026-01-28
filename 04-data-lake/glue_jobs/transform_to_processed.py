"""
AWS Glue Job: Transform to Processed Layer

This script transforms raw data into the processed layer:
- Cleanses and validates data
- Applies business logic
- Standardizes schemas
- Optimizes file format and compression
"""
import sys
from awsglue.transforms import *
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from awsglue.context import GlueContext
from awsglue.job import Job
from awsglue.dynamicframe import DynamicFrame
from pyspark.sql.functions import (
    col, when, trim, upper, lower, regexp_replace,
    to_date, coalesce, lit, current_timestamp, year, month, dayofmonth,
    count, sum as _sum, avg
)
from pyspark.sql.types import *
from pyspark.sql.utils import *

# Initialize Glue context
glueContext = GlueContext(SparkContext.getOrCreate())
spark = glueContext.spark_session
job = Job(glueContext)

# Get job parameters
args = getResolvedOptions(sys.argv, {
    'JOB_NAME',
    'SOURCE_DATABASE',
    'SOURCE_TABLE',
    'DESTINATION_BUCKET',
    'DESTINATION_PREFIX',
    'SOURCE_TABLE_CONDITION'  # Optional WHERE clause
})

job.init(args['JOB_NAME'], args)

# Parameters
source_database = args['SOURCE_DATABASE']
source_table = args['SOURCE_TABLE']
dest_bucket = args['DESTINATION_BUCKET']
dest_prefix = args.get('DESTINATION_PREFIX', 'processed')
condition = args.get('SOURCE_TABLE_CONDITION', '')

# ============================================================================
# Read from Raw Layer (via Glue Catalog)
# ============================================================================

# Read from Glue Catalog table
dynamic_frame = glueContext.create_dynamic_frame.from_catalog(
    database=source_database,
    table_name=source_table,
    transformation_ctx="source_frame"
)

df = dynamic_frame.toDF()

# Apply condition if provided
if condition:
    df = df.filter(condition)

print(f"Read {df.count()} records from {source_database}.{source_table}")

# ============================================================================
# Data Cleansing and Validation
# ============================================================================

def clean_string_columns(df):
    """Clean string columns by trimming and standardizing case"""
    for column in df.columns:
        if dict(df.dtypes)[column] == 'string':
            df = df.withColumn(column, trim(col(column)))
    return df

def standardize_dates(df):
    """Standardize date columns to ISO format"""
    date_columns = [c for c, t in df.dtypes if 'date' in c.lower()]

    for date_col in date_columns:
        try:
            df = df.withColumn(date_col, to_date(col(date_col), 'yyyy-MM-dd'))
        except:
            print(f"Warning: Could not convert {date_col} to date")

    return df

def remove_duplicates(df, keys):
    """Remove duplicate records based on key columns"""
    df = df.dropDuplicates(subset=keys)
    return df

def handle_nulls(df):
    """Handle null values based on business rules"""
    # For numeric columns, fill with 0
    numeric_cols = [c for c, t in df.dtypes if t in ('int', 'bigint', 'double', 'float')]

    for numeric_col in numeric_cols:
        df = df.withColumn(numeric_col, coalesce(col(numeric_col), lit(0)))

    # For string columns, fill with 'UNKNOWN'
    string_cols = [c for c, t in df.dtypes if t == 'string']

    for string_col in string_cols:
        df = df.withColumn(string_col, coalesce(col(string_col), lit('UNKNOWN')))

    return df

# Apply cleansing
df = clean_string_columns(df)
df = standardize_dates(df)

# Remove invalid records (basic validation)
# Example: Remove records with null key fields
key_fields = ['order_id', 'customer_id', 'product_id']
existing_keys = [k for k in key_fields if k in df.columns]

if existing_keys:
    df = df.dropna(subset=existing_keys)

# Remove duplicates
if existing_keys:
    df = remove_duplicates(df, existing_keys)

print(f"After cleansing: {df.count()} records")

# ============================================================================
# Business Logic Transformations
# ============================================================================

def apply_business_logic(df):
    """Apply business-specific transformations"""

    # Example: Calculate derived columns
    if 'quantity' in df.columns and 'unit_price' in df.columns:
        df = df.withColumn(
            'revenue',
            col('quantity') * col('unit_price')
        )

    # Example: Standardize country codes
    if 'country' in df.columns:
        df = df.withColumn('country', upper(col('country')))

    # Example: Categorize customers
    if 'total_purchases' in df.columns:
        df = df.withColumn(
            'customer_segment',
            when(col('total_purchases') > 10000, 'VIP')
            .when(col('total_purchases') > 5000, 'HIGH_VALUE')
            .when(col('total_purchases') > 1000, 'MEDIUM')
            .otherwise('LOW')
        )

    # Example: Add processing timestamp
    df = df.withColumn('processed_timestamp', current_timestamp())

    return df

df = apply_business_logic(df)

# ============================================================================
# Data Quality Checks
# ============================================================================

def run_quality_checks(df):
    """Run data quality checks and log results"""

    checks = {}

    # Check 1: No null key fields
    for key in existing_keys:
        null_count = df.filter(col(key).isNull()).count()
        checks[f'null_{key}'] = null_count
        if null_count > 0:
            print(f"WARNING: {null_count} null values in {key}")

    # Check 2: No negative values in amount fields
    amount_fields = ['revenue', 'amount', 'price', 'quantity']
    for field in amount_fields:
        if field in df.columns:
            negative_count = df.filter(col(field) < 0).count()
            checks[f'negative_{field}'] = negative_count
            if negative_count > 0:
                print(f"WARNING: {negative_count} negative values in {field}")

    # Check 3: Valid date ranges
    date_fields = ['order_date', 'created_at']
    for field in date_fields:
        if field in df.columns:
            future_count = df.filter(col(field) > current_timestamp()).count()
            checks[f'future_{field}'] = future_count
            if future_count > 0:
                print(f"WARNING: {future_count} future dates in {field}")

    # Check 4: Record count
    checks['total_records'] = df.count()

    return checks

quality_results = run_quality_checks(df)
print(f"Quality check results: {quality_results}")

# ============================================================================
# Partitioning and Optimization
# ============================================================================

# Ensure partition columns exist
if 'order_date' in df.columns:
    df = df.withColumn('year', year(col('order_date')))
    df = df.withColumn('month', month(col('order_date')))
    df = df.withColumn('day', dayofmonth(col('order_date')))
elif 'event_date' in df.columns:
    df = df.withColumn('year', year(col('event_date')))
    df = df.withColumn('month', month(col('event_date')))
    df = df.withColumn('day', dayofmonth(col('event_date')))

# Repartition for optimal file size
# Target: ~128MB per partition (balance between parallelism and file size)
num_partitions = max(1, df.count() // 1000000)  # Adjust based on data volume
df = df.repartition(num_partitions)

# ============================================================================
# Write to Processed Layer (S3)
# ============================================================================

# Convert back to DynamicFrame
processed_frame = DynamicFrame.fromDF(df, glueContext, "processed_frame")

# Write to S3 as Parquet with Snappy compression
destination = f"s3://{dest_bucket}/{dest_prefix}/"

glueContext.write_dynamic_frame.from_options(
    frame=processed_frame,
    connection_type="s3",
    connection_options={
        "path": destination,
        "partitionKeys": ["year", "month", "day"]
    },
    format="parquet",
    format_options={
        "compression": "snappy"
    },
    transformation_ctx="processed_data_sink"
)

print(f"Successfully wrote processed data to {destination}")

# ============================================================================
# Update Glue Catalog
# ============================================================================

# Update or create table in Glue Catalog
# This can be automated with a crawler

print("Transformation job completed successfully")

# Commit job
job.commit()

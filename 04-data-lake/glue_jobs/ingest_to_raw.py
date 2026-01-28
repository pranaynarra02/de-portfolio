"""
AWS Glue Job: Ingest to Raw Layer

This script ingests data from various sources into the raw layer
of the data lake with minimal transformation.
"""
import sys
from awsglue.transforms import *
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from awsglue.context import GlueContext
from awsglue.job import Job
from awsglue.dynamicframe import DynamicFrame
from pyspark.sql.functions import (
    col, current_timestamp, input_file_name, lit, year, month, dayofmonth
)

# Initialize Glue context
glueContext = GlueContext(SparkContext.getOrCreate())
spark = glueContext.spark_session
job = Job(glueContext)

# Get job parameters
args = getResolvedOptions(sys.argv, {
    'JOB_NAME',
    'SOURCE_TYPE',
    'SOURCE_LOCATION',
    'SOURCE_CONNECTION',
    'DESTINATION_BUCKET',
    'DESTINATION_PREFIX',
    'FILE_FORMAT'
})

job.init(args['JOB_NAME'], args)

# Parameters
source_type = args.get('SOURCE_TYPE', 's3')  # s3, jdbc, dynamodb
source_location = args['SOURCE_LOCATION']
source_connection = args.get('SOURCE_CONNECTION')
dest_bucket = args['DESTINATION_BUCKET']
dest_prefix = args.get('DESTINATION_PREFIX', 'raw')
file_format = args.get('FILE_FORMAT', 'parquet')  # parquet, json, csv

# Log job start
print(f"Starting ingestion job: {args['JOB_NAME']}")
print(f"Source: {source_type} - {source_location}")
print(f"Destination: s3://{dest_bucket}/{dest_prefix}/")

# ============================================================================
# Read from Source
# ============================================================================

def read_from_source(source_type, location, connection=None):
    """Read data from the specified source"""
    if source_type == 's3':
        # Read from S3
        dynamic_frame = glueContext.create_dynamic_frame.from_options(
            connection_type="s3",
            connection_options={
                "paths": [location],
                "recurse": True
            },
            format="json" if location.endswith('.json') else "csv"
        )
        return dynamic_frame

    elif source_type == 'jdbc':
        # Read from JDBC (RDS, Redshift, etc.)
        dynamic_frame = glueContext.create_dynamic_frame.from_options(
            connection_type="custom.jdbc",
            connection_options={
                "url": connection,
                "dbtable": "(SELECT * FROM source_table) AS source_data",
                "user": "username",
                "password": "password"
            }
        )
        return dynamic_frame

    elif source_type == 'dynamodb':
        # Read from DynamoDB
        dynamic_frame = glueContext.create_dynamic_frame.from_options(
            connection_type="dynamodb",
            connection_options={
                "dynamodb.input.tableName": location,
                "dynamodb.throughput.read.percent": "1.0"
            }
        )
        return dynamic_frame

    elif source_type == 'kinesis':
        # Read from Kinesis (for streaming data)
        dynamic_frame = glueContext.create_dynamic_frame.from_options(
            connection_type="kinesis",
            connection_options={
                "streamName": location,
                "classification": "json",
                "startingPosition": "TRIM_HORIZON"
            }
        )
        return dynamic_frame

    else:
        raise ValueError(f"Unsupported source type: {source_type}")

# Read data
source_frame = read_from_source(source_type, source_location, source_connection)

# Convert to DataFrame for transformations
df = source_frame.toDF()

print(f"Read {df.count()} records from source")

# ============================================================================
# Apply Minimal Transformations (Raw Layer)
# ============================================================================

# Add metadata columns
df = df.withColumn("ingestion_timestamp", current_timestamp())
df = df.withColumn("source_file", input_file_name())
df = df.withColumn("source_type", lit(source_type))

# Add partition columns from date field if available
if 'date' in df.columns or 'event_date' in df.columns or 'order_date' in df.columns:
    date_col = 'date' if 'date' in df.columns else \
               'event_date' if 'event_date' in df.columns else 'order_date'

    df = df.withColumn("year", year(col(date_col)))
    df = df.withColumn("month", month(col(date_col)))
    df = df.withColumn("day", dayofmonth(col(date_col)))
else:
    # Use ingestion date for partitioning
    df = df.withColumn("year", year(current_timestamp()))
    df = df.withColumn("month", month(current_timestamp()))
    df = df.withColumn("day", dayofmonth(current_timestamp()))

# Data quality check - remove completely empty records
df = df.dropna(how='all')

print(f"After filtering: {df.count()} records")

# ============================================================================
# Write to Raw Layer (S3)
# ============================================================================

# Convert back to DynamicFrame
raw_frame = DynamicFrame.fromDF(df, glueContext, "raw_frame")

# Write to S3 with partitioning
destination = f"s3://{dest_bucket}/{dest_prefix}/"

glueContext.write_dynamic_frame.from_options(
    frame=raw_frame,
    connection_type="s3",
    connection_options={
        "path": destination,
        "partitionKeys": ["year", "month", "day"]
    },
    format=file_format,
    transformation_ctx="raw_data_sink"
)

print(f"Successfully wrote data to {destination}")

# ============================================================================
# Update Glue Catalog
# ============================================================================

# Create or update table in Glue Catalog
# This can be done automatically by a crawler or manually

print("Ingestion job completed successfully")

# Commit job
job.commit()

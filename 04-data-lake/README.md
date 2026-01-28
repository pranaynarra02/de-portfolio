# Data Lake Project

Enterprise-grade data lake implementation using AWS S3 for storage and AWS Glue for ETL processing. Demonstrates building a scalable, cost-effective data lake with proper organization, security, and lifecycle management.

## Architecture

```
┌─────────────────┐     ┌─────────────────┐     ┌─────────────────┐
│   Data Sources  │────▶│   Ingestion     │────▶│     S3          │
│                 │     │                 │     │                 │
│ • Databases     │     │ • AWS DMS       │     │ • raw/          │
│ • SaaS Apps     │     │ • Lambda        │     │ • processed/    │
│ • APIs          │     │ • Glue Crawler  │     │ • curated/      │
│ • Files         │     │ • EventBridge   │     │ • temp/         │
└─────────────────┘     └─────────────────┘     └────────┬────────┘
                                                        │
                                                        ▼
                                               ┌─────────────────┐
                                               │   Consumption   │
                                               │                 │
                                               │ • Athena        │
                                               │ • Redshift      │
                                               │ • SageMaker     │
                                               │ • QuickSight    │
                                               └─────────────────┘
```

## Features

- 🏗️ **Medallion Architecture**: Raw, Processed, Curated layers
- 🔒 **Security**: Encryption, IAM policies, bucket policies
- 💰 **Cost Optimization**: Lifecycle policies, S3 Intelligent Tiering
- 📊 **Partitioning**: Hive-style partitioning for query performance
- 🏷️ **Catalog**: Glue Data Catalog for metadata management
- 🔍 **Discovery**: Glue Crawlers for automatic schema discovery
- ⚡ **Serverless**: Athena for query, Glue for ETL

## Technology Stack

- **AWS S3**: Object storage
- **AWS Glue**: Serverless ETL
- **Amazon Athena**: Serverless SQL queries
- **AWS Lambda**: Event-driven compute
- **AWS DMS**: Database migration
- **Amazon SNS/SQS**: Messaging
- **Terraform**: Infrastructure as Code

## Project Structure

```
04-data-lake/
├── terraform/                  # Infrastructure as Code
│   ├── main.tf
│   ├── variables.tf
│   ├── s3.tf
│   ├── glue.tf
│   ├── lambda.tf
│   └── outputs.tf
├── glue_jobs/                  # Glue ETL scripts
│   ├── ingest_to_raw.py
│   ├── transform_to_processed.py
│   ├── aggregate_to_curated.py
│   └── data_quality.py
├── lambda_functions/           # Lambda handlers
│   ├── s3_event_handler.py
│   ├── data_validator.py
│   └── metadata_sync.py
├── sql/                        # Athena queries
│   ├── exploratory/
│   ├── reports/
│   └── dashboards/
├── scripts/                    # Utility scripts
│   ├── setup_lake.py
│   ├── run_crawler.py
│   └── query_athena.py
├── config/                     # Configuration files
│   ├── crawler_config.json
│   └── partition_keys.yaml
└── tests/                      # Tests
```

## S3 Bucket Structure

```
s3://data-lake-bucket/
├── raw/                        # Landing zone for raw data
│   ├── sales/
│   │   ├── year=2024/
│   │   │   ├── month=01/
│   │   │   └── month=02/
│   ├── customers/
│   └── products/
├── processed/                  # Cleaned and validated data
│   ├── sales/
│   │   ├── year=2024/
│   │   │   ├── month=01/
│   │   │   │   └── day=01/
│   ├── customer_360/
│   └── inventory/
├── curated/                    # Aggregated for BI
│   ├── fact_sales/
│   ├── dim_customer/
│   ├── dim_product/
│   └── agg_metrics/
└── temp/                       # Temporary processing files
    └── staging/
```

## Medallion Architecture

### Bronze (Raw) Layer

- **Purpose**: Raw data ingestion with minimal transformation
- **Format**: Original format (JSON, CSV, database dump)
- **Retention**: Long-term (7 years)
- **Access**: Data engineers only
- **Quality**: As-is, with basic validation

### Silver (Processed) Layer

- **Purpose**: Cleaned, validated, and conformed data
- **Format**: Parquet/ORC with Snappy compression
- **Retention**: 2 years
- **Access**: Data engineers, analysts
- **Quality**: Validated against schema

### Gold (Curated) Layer

- **Purpose**: Business-ready aggregated data
- **Format**: Parquet with columnar optimization
- **Retention**: 1 year
- **Access**: All business users
- **Quality**: SLA-guaranteed, documented

## Setup Instructions

### 1. Configure AWS Credentials

```bash
aws configure
```

### 2. Initialize Terraform

```bash
cd terraform
terraform init
terraform plan
terraform apply
```

### 3. Run Glue Crawler

```bash
python scripts/run_crawler.py --crawler raw-crawler
```

### 4. Query with Athena

```bash
python scripts/query_athena.py \
  --database data_lake \
  --query "SELECT * FROM raw_sales LIMIT 10"
```

## Infrastructure as Code

### Main Terraform Configuration

```hcl
# S3 Buckets
resource "aws_s3_bucket" "data_lake" {
  bucket = "my-data-lake-bucket"
  # Encryption, versioning, lifecycle rules
}

# Glue Catalog Database
resource "aws_glue_catalog_database" "data_lake" {
  name = "data_lake"
}

# Glue Crawlers
resource "aws_glue_crawler" "raw_crawler" {
  # Configuration for raw data crawler
}

# IAM Roles
resource "aws_iam_role" "glue_role" {
  # Permissions for Glue jobs
}
```

## Glue Jobs

### Ingest to Raw Layer

```python
import sys
from awsglue.transforms import *
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from awsglue.context import GlueContext
from awsglue.job import Job

glueContext = GlueContext(SparkContext.getOrCreate())
dynamic_frame = glueContext.create_dynamic_frame.from_options(
    connection_type="s3",
    connection_options={
        "paths": ["s3://source-bucket/data/"]
    }
)
glueContext.write_dynamic_frame.from_options(
    frame=dynamic_frame,
    connection_type="s3",
    connection_options={
        "path": "s3://data-lake-bucket/raw/"
    }
)
```

### Transform to Processed Layer

```python
# Clean, validate, and transform data
transformed_frame = ApplyMapping.apply(
    frame=dynamic_frame,
    mappings=[
        ("old_name", "string", "new_name", "string"),
        # Field mappings
    ]
)

# Partition by date
glueContext.write_dynamic_frame.from_options(
    frame=transformed_frame,
    connection_type="s3",
    connection_options={
        "path": "s3://data-lake-bucket/processed/",
        "partitionKeys": ["year", "month", "day"]
    },
    format="parquet"
)
```

## Athena Queries

### Query Raw Data

```sql
SELECT *
FROM raw_sales
WHERE year = '2024' AND month = '01'
LIMIT 100;
```

### Join Tables

```sql
SELECT
    s.order_id,
    c.customer_name,
    p.product_name,
    s.quantity,
    s.revenue
FROM processed_sales s
JOIN dim_customers c ON s.customer_id = c.customer_id
JOIN dim_products p ON s.product_id = p.product_id
WHERE s.year = '2024'
  AND s.month = '01';
```

### Aggregate Metrics

```sql
SELECT
    product_category,
    COUNT(*) AS total_orders,
    SUM(revenue) AS total_revenue,
    AVG(revenue) AS avg_order_value
FROM processed_sales
WHERE year = '2024'
GROUP BY product_category
ORDER BY total_revenue DESC;
```

## Partitioning Strategy

### Date-based Partitioning

```
processed/
├── year=2024/
│   ├── month=01/
│   │   ├── day=01/
│   │   ├── day=02/
│   │   └── ...
```

### Benefits:

- **Query Performance**: Partition pruning
- **Cost Reduction**: Scan less data
- **Manageability**: Easy data retention
- **Parallel Processing**: Distributed queries

## Data Lifecycle

### Lifecycle Policies

```json
{
  "Rules": [
    {
      "Id": "RawDataRetention",
      "Status": "Enabled",
      "Transitions": [
        {
          "Days": 90,
          "StorageClass": "STANDARD_IA"
        },
        {
          "Days": 180,
          "StorageClass": "GLACIER"
        }
      ],
      "Expiration": {
        "Days": 2555  # 7 years
      }
    }
  ]
}
```

### Storage Classes

| Class | Use Case | Cost | Availability |
|-------|----------|------|--------------|
| STANDARD | Frequently accessed | $$ | 99.99% |
| IA | Infrequently accessed | $ | 99.9% |
| GLACIER | Archive | ¢ | 99.99% |
| DEEP_ARCHIVE | Long-term archive | ¢¢ | 99.99% |

## Security

### Encryption at Rest

```hcl
resource "aws_s3_bucket_server_side_encryption_configuration" "encryption" {
  bucket = aws_s3_bucket.data_lake.id

  rule {
    apply_server_side_encryption_by_default {
      sse_algorithm = "AES256"
    }
  }
}
```

### Bucket Policy

```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Effect": "Deny",
      "Principal": "*",
      "Action": "s3:*",
      "Resource": "arn:aws:s3:::data-lake-bucket/*",
      "Condition": {
        "Bool": {
          "aws:SecureTransport": "false"
        }
      }
    }
  ]
}
```

### IAM Best Practices

- Least privilege access
- Separate roles for read/write
- MFA for console access
- Audit with CloudTrail

## Monitoring

### CloudWatch Metrics

- S3 bucket size
- Number of objects
- Glue job duration
- Athena query duration
- Data scanned by queries

### Alarms

```hcl
resource "aws_cloudwatch_metric_alarm" "glue_failure" {
  alarm_name = "glue-job-failures"
  metric_name = "glue.driver.error.count"
  # Configuration
}
```

## Cost Optimization

### S3 Intelligent Tiering

```hcl
resource "aws_s3_bucket_intelligent_tiering_configuration" "config" {
  bucket = aws_s3_bucket.data_lake.id
  name = "entire-bucket"

  tiering {
    days = 90
    access_tier = "ARCHIVE_ACCESS"
  }
}
```

### Athena Cost Controls

- Use partition pruning
- Limit result sets
- Use CTAS for repeated queries
- Compress data formats

## Testing

```bash
# Unit tests
pytest tests/unit/

# Integration tests with LocalStack
pytest tests/integration/ --localstack
```

## Troubleshooting

### Glue Job Failures

```bash
# Check CloudWatch logs
aws logs tail /aws-glue/jobs/output --follow

# View job metrics
aws glue get-job-run --job-name my-job --run-id RUND
```

### Athena Query Issues

```bash
# Check query status
aws athena get-query-execution --query-execution-id QUERY-ID
```

## Extension Ideas

- [ ] Add S3 Event Notifications
- [ ] Implement S3 Cross-Region Replication
- [ ] Add Lake Formation for fine-grained access
- [ ] Implement Redshift Spectrum
- [ ] Add AWS Step Functions for orchestration

## License

MIT

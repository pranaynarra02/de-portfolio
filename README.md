# Data Engineering Portfolio

A comprehensive collection of data engineering projects showcasing skills in ETL pipelines, data warehousing, real-time streaming, data lakes, and data quality.

## Projects Overview

| Project | Technology Stack | Description |
|---------|----------------|-------------|
| [ETL Pipeline](./01-etl-pipeline/) | Python, Pandas, Airflow, PostgreSQL | Batch data processing with scheduled workflows |
| [Data Warehouse](./02-data-warehouse/) | dbt, Snowflake, SQL | Modern analytics engineering with transformations |
| [Real-time Streaming](./03-realtime-streaming/) | Kafka, Spark Streaming, Python | Event-driven data pipelines |
| [Data Lake](./04-data-lake/) | AWS S3, Glue, Athena | Scalable data lake architecture |
| [Data Quality](./05-data-quality/) | Great Expectations, Python | Data validation and quality checks |

## Getting Started

Each project is self-contained with its own README. Navigate to individual project directories for setup instructions.

```bash
# Clone repository
git clone <your-repo-url>
cd de-portfolio

# Navigate to specific project
cd 01-etl-pipeline
```

## Tech Stack

- **Languages**: Python, SQL, Scala
- **Orchestration**: Apache Airflow
- **Storage**: PostgreSQL, Snowflake, AWS S3
- **Processing**: Apache Spark, Pandas
- **Streaming**: Apache Kafka
- **Transformation**: dbt
- **Quality**: Great Expectations
- **Cloud**: AWS (S3, Glue, Athena, Kinesis)

## Architecture

```
┌─────────────────────────────────────────────────────────────┐
│                      Data Sources                           │
│  (APIs, Databases, Logs, IoT, SaaS Platforms)              │
└─────────────────────┬───────────────────────────────────────┘
                      │
                      ▼
┌─────────────────────────────────────────────────────────────┐
│                   Ingestion Layer                           │
│  (Kafka, Kinesis, Airflow, Custom Scripts)                 │
└─────────────────────┬───────────────────────────────────────┘
                      │
                      ▼
┌─────────────────────────────────────────────────────────────┐
│                   Processing Layer                          │
│  (Spark, Pandas, dbt, AWS Glue)                            │
└─────────────────────┬───────────────────────────────────────┘
                      │
                      ▼
┌─────────────────────────────────────────────────────────────┐
│                   Storage Layer                             │
│  (S3, PostgreSQL, Snowflake, Redshift)                     │
└─────────────────────┬───────────────────────────────────────┘
                      │
                      ▼
┌─────────────────────────────────────────────────────────────┐
│                   Serving Layer                             │
│  (Athena, Redshift, APIs, Dashboards)                      │
└─────────────────────────────────────────────────────────────┘
```

## Contact

- **Portfolio**: [Your Portfolio Link]
- **LinkedIn**: [Your LinkedIn]
- **Email**: [Your Email]

## License

MIT License

# ETL Pipeline Project

A robust ETL (Extract, Transform, Load) pipeline that processes sales data from multiple sources, transforms it using business logic, and loads it into a data warehouse.

## Architecture

```
┌──────────────┐     ┌──────────────┐     ┌──────────────┐
│   Extract    │────▶│  Transform   │────▶│     Load     │
│              │     │              │     │              │
│ • API        │     │ • Clean      │     │ • PostgreSQL │
│ • CSV        │     │ • Aggregate  │     │ • Parquet    │
│ • Database  │     │ • Validate   │     │ • S3         │
└──────────────┘     └──────────────┘     └──────────────┘
```

## Features

- 🔄 **Multi-source extraction**: APIs, CSV files, databases
- 🧹 **Data cleaning**: Handle nulls, duplicates, type conversions
- 📊 **Business logic**: Calculate metrics, KPIs, aggregations
- ⏰ **Scheduled execution**: Airflow DAG orchestration
- 📝 **Data validation**: Schema validation and quality checks
- 🔄 **Incremental loading**: Only process new/changed data

## Technology Stack

- **Python 3.11+**: Core language
- **Apache Airflow**: Workflow orchestration
- **Pandas**: Data transformation
- **SQLAlchemy**: Database operations
- **PostgreSQL**: Target data warehouse
- **pytest**: Testing

## Project Structure

```
01-etl-pipeline/
├── dags/                    # Airflow DAGs
│   └── sales_etl_dag.py
├── data/                    # Sample data files
│   ├── raw/
│   └── processed/
├── scripts/                 # ETL scripts
│   ├── extract.py
│   ├── transform.py
│   ├── load.py
│   └── utils.py
├── sql/                     # SQL scripts
│   ├── schema.sql
│   └── queries.sql
├── tests/                   # Unit tests
│   ├── test_extract.py
│   ├── test_transform.py
│   └── test_load.py
├── requirements.txt
├── Dockerfile
└── docker-compose.yml
```

## Setup Instructions

### 1. Install Dependencies

```bash
cd 01-etl-pipeline
pip install -r requirements.txt
```

### 2. Set up PostgreSQL

```bash
docker-compose up -d postgres
```

### 3. Initialize Database

```bash
psql -h localhost -U admin -d sales_dw -f sql/schema.sql
```

### 4. Configure Airflow

```bash
export AIRFLOW_HOME=$(pwd)/airflow
airflow db init
airflow users create --username admin --password admin --role Admin --email admin@example.com
```

### 5. Start Airflow

```bash
airflow scheduler &
airflow webserver --port 8080
```

### 6. Run Pipeline Manually

```bash
# Run full ETL
python scripts/run_etl.py

# Or run individual stages
python scripts/extract.py
python scripts/transform.py
python scripts/load.py
```

## Usage Examples

### Run ETL Pipeline

```python
from scripts.extract import extract_data
from scripts.transform import transform_data
from scripts.load import load_data

# Extract from sources
raw_data = extract_data(sources=['api', 'csv', 'database'])

# Transform data
transformed_data = transform_data(
    raw_data,
    cleaning_rules=['remove_nulls', 'standardize_dates']
)

# Load to warehouse
load_data(transformed_data, destination='postgres')
```

### Airflow DAG

The pipeline runs daily at 2 AM UTC:

```python
# Schedule: 0 2 * * *
```

## Data Flow

1. **Extract**: Pull data from 3 sources
   - REST API: `/api/sales` endpoint
   - CSV files: Local directory monitoring
   - PostgreSQL: Source transaction database

2. **Transform**: Apply business logic
   - Currency conversion (USD → EUR)
   - Date standardization (UTC)
   - Product category mapping
   - Customer segmentation
   - Sales aggregation (daily/monthly)

3. **Load**: Store processed data
   - Fact tables: transactions, orders
   - Dimension tables: customers, products, time
   - Incremental updates via upsert

## Monitoring

- **Airflow UI**: http://localhost:8080
- **Logs**: `airflow/logs/`
- **Metrics**: Custom stats in PostgreSQL

## Testing

```bash
# Run all tests
pytest tests/ -v

# Run specific test file
pytest tests/test_transform.py -v

# With coverage
pytest tests/ --cov=scripts --cov-report=html
```

## Performance

- **Processing**: ~100K rows/sec
- **Memory**: 2GB base, scales with data
- **Incremental runs**: < 1 minute for daily updates

## Extension Ideas

- [ ] Add CDC (Change Data Capture) from source DB
- [ ] Implement SCD Type 2 for dimension tables
- [ ] Add data quality checks with Great Expectations
- [ ] Parallel processing with Dask or Ray
- [ ] Real-time streaming integration

## License

MIT

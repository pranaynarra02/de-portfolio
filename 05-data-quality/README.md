# Data Quality Project

Comprehensive data quality testing framework using Great Expectations. Validates data across the pipeline, ensuring data integrity, completeness, and accuracy for downstream consumption.

## Architecture

```
┌─────────────────┐     ┌─────────────────┐     ┌─────────────────┐
│   Data Sources  │────▶│  Validation     │────▶│   Actions       │
│                 │     │                 │     │                 │
│ • Databases     │     │ • Great         │     │ • Pass/Fail     │
│ • S3 Buckets    │     │   Expectations  │     │ • Notifications │
│ • Data Frames   │     │ • Custom Tests  │     │ • Block Load    │
│ • APIs          │     │ • Profiling     │     │ • Metrics Store │
└─────────────────┘     └─────────────────┘     └─────────────────┘
```

## Features

- ✅ **Data Validation**: Comprehensive test suite for data quality
- 📊 **Data Profiling**: Automated data exploration
- 🚨 **Alerting**: Notifications on test failures
- 📈 **Metrics**: Data quality dashboards
- 🔄 **CI/CD**: Integration with pipelines
- 📝 **Documentation**: Auto-generated expectations docs

## Technology Stack

- **Great Expectations**: Data quality framework
- **Python**: Test implementation
- **SQL**: Database validations
- **Airflow**: Pipeline integration
- **Slack/Email**: Alerting

## Project Structure

```
05-data-quality/
├── great_expectations/
│   ├── great_expectations.yml
│   ├── expectations/
│   │   ├── sales_expectations.json
│   │   ├── customer_expectations.json
│   │   └── product_expectations.json
│   ├── plugins/
│   │   └── expectations/
│   ├── checkpoints/
│   │   ├── sales_checkpoint.yml
│   │   └── customer_checkpoint.yml
│   └── datasources/
│       └── postgres_datasource.yml
├── tests/
│   ├── unit/
│   ├── integration/
│   └── suite/
├── scripts/
│   ├── run_validation.py
│   ├── build_docs.py
│   └── slack_notifier.py
├── config/
│   └── expectations_config.yaml
└── requirements.txt
```

## Setup Instructions

### 1. Install Dependencies

```bash
pip install great_expectations sqlalchemy psycopg2-binary pandas
```

### 2. Initialize Great Expectations

```bash
cd 05-data-quality
great_expectations init
```

### 3. Configure Datasource

```bash
python scripts/configure_datasource.py \
  --type postgres \
  --connection_string "postgresql://user:pass@localhost/db"
```

### 4. Run Validation

```bash
python scripts/run_validation.py \
  --checkpoint sales_checkpoint \
  --batch_kwargs '{"table": "sales"}'
```

## Expectations

### Column Map Expectations

```python
# Example: Schema expectations
batch.expect_column_to_exist('order_id')
batch.expect_column_to_exist('customer_id')
batch.expect_column_to_exist('revenue')

# Example: Type expectations
batch.expect_column_values_to_be_of_type('order_id', 'string')
batch.expect_column_values_to_be_of_type('revenue', 'float')

# Example: Value expectations
batch.expect_column_values_to_not_be_null('order_id')
batch.expect_column_values_to_be_unique('order_id')
batch.expect_column_values_to_be_between('revenue', min_value=0)
```

### Table Expectations

```python
# Row count expectations
batch.expect_table_row_count_to_be_between(min_value=1000, max_value=1000000)

# Column count expectations
batch.expect_table_column_count_to_equal(value=15)

# Column presence expectations
batch.expect_table_columns_to_match_ordered_list([
    'order_id', 'customer_id', 'product_id', 'quantity',
    'unit_price', 'discount', 'revenue', 'order_date'
])
```

### Multi-Column Expectations

```python
# Conditional expectations
batch.expect_column_values_to_be_in_set(
    'status',
    value_set=['pending', 'completed', 'cancelled', 'refunded']
)

# Cross-column expectations
batch.expect_column_pair_values_a_to_be_greater_than_b(
    column_a='list_price',
    column_b='sale_price'
)
```

## Checkpoints

### YAML Configuration

```yaml
name: sales_checkpoint
config_version: 2.0
class_name: SimpleCheckpoint
run_name_template: "%Y%m%d-%H%M%S-sales-validation"

validations:
  - batch_request:
      datasource_name: postgres_datasource
      data_connector_name: default_inferred_data_connector_name
      data_asset_name: sales
      data_connector_query:
        index: -1
    expectation_suite_name: sales_expectations
```

### Python Execution

```python
from great_expectations import get_context

context = get_context()

checkpoint_result = context.run_checkpoint(
    checkpoint_name="sales_checkpoint",
    validations=[
        {
            "batch_request": {
                "datasource_name": "postgres_datasource",
                "data_connector_name": "default_inferred_data_connector_name",
                "data_asset_name": "sales",
            },
            "expectation_suite_name": "sales_expectations"
        }
    ]
)

if not checkpoint_result.success:
    # Handle validation failure
    send_alert(checkpoint_result)
```

## Custom Expectations

### Range Expectation with Dynamic Bounds

```python
from great_expectations.execution_engine import PandasExecutionEngine
from great_expectations.expectations import Expectation

class ExpectColumnValuesToBeWithinDynamicRange(Expectation):
    """Validate values are within mean +/- N*stddev"""

    map_metric = "column_values.within_dynamic_range"

    def _validation(
        self,
        execution_engine: PandasExecutionEngine,
        metric_domain_kwargs,
        metric_value_kwargs,
        metric_dependencies,
        expectation_kwargs,
    ):
        mean, stddev = execution_engine.get_metric(
            metric="column.mean",
            **metric_domain_kwargs
        )

        lower_bound = mean - (stddev * expectation_kwargs.get("stddev_threshold", 3))
        upper_bound = mean + (stddev * expectation_kwargs.get("stddev_threshold", 3))

        return column_values.between(lower_bound, upper_bound)
```

### Email Format Expectation

```python
import re

class ExpectColumnValuesToMatchEmailFormat(Expectation):
    """Validate email format"""

    def _validation(self, batch, column):
        email_pattern = r'^[a-zA-Z0-9._%+-]+@[a-zA-Z0-9.-]+\.[a-zA-Z]{2,}$'

        return batch[column].apply(
            lambda x: bool(re.match(email_pattern, str(x)))
        )
```

## Data Profiling

```python
from great_expectations.profile import BasicSuiteProfiler

profiler = BasicSuiteProfiler(profile_dataset=DF)

suite = profiler.build_suite()
context.add_expectation_suite(
    expectation_suite=suite,
    expectation_suite_name="sales_profile"
)
```

## Documentation

### Generate Docs

```bash
# Build HTML documentation
python scripts/build_docs.py --build-docs

# Serve locally
great_expectations docs serve
```

### Data Docs

Auto-generated documentation includes:
- Expectation definitions
- Validation results
- Data profiles
- Sample data views

## Alerting

### Slack Integration

```python
import requests
import os

def send_slack_alert(validation_result):
    webhook_url = os.getenv('SLACK_WEBHOOK_URL')

    color = "danger" if not validation_result.success else "good"
    text = "Validation Failed!" if not validation_result.success else "Validation Passed!"

    payload = {
        "attachments": [{
            "color": color,
            "title": text,
            "text": f"Checkpoint: {validation_result.checkpoint_id}",
            "fields": [
                {"title": "Total Tests", "value": validation_result.statistics["evaluated_expectations"]},
                {"title": "Passed", "value": validation_result.statistics["successful_expectations"]},
                {"title": "Failed", "value": validation_result.statistics["unsuccessful_expectations"]}
            ]
        }]
    }

    requests.post(webhook_url, json=payload)
```

### Email Integration

```python
import smtplib
from email.mime.text import MIMEText

def send_email_alert(validation_result, recipient):
    msg = MIMEText(f"""
    Validation Results for {validation_result.checkpoint_id}

    Status: {'FAILED' if not validation_result.success else 'PASSED'}
    Total Tests: {validation_result.statistics['evaluated_expectations']}
    Passed: {validation_result.statistics['successful_expectations']}
    Failed: {validation_result.statistics['unsuccessful_expectations']}
    """)

    msg['Subject'] = f"Data Quality Alert: {validation_result.checkpoint_id}"
    msg['To'] = recipient

    with smtplib.SMTP('smtp.gmail.com', 587) as server:
        server.send_message(msg)
```

## CI/CD Integration

### GitHub Actions

```yaml
name: Data Quality Tests

on: [push, pull_request]

jobs:
  validate:
    runs-on: ubuntu-latest
    steps:
      - uses: actions/checkout@v2
      - uses: actions/setup-python@v2
        with:
          python-version: '3.9'
      - name: Install dependencies
        run: pip install -r requirements.txt
      - name: Run validation
        run: python scripts/run_validation.py
      - name: Upload results
        uses: actions/upload-artifact@v2
        with:
          name: validation-results
          path: great_expectations/uncommitted/
```

### Airflow Integration

```python
from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime
import sys

def validate_data(**context):
    from scripts.run_validation import main

    result = main(checkpoint='sales_checkpoint')

    if not result.success:
        raise ValueError("Data validation failed!")

    return result.success

with DAG('data_quality_dag', schedule_interval='@daily') as dag:
    validate_task = PythonOperator(
        task_id='validate_sales_data',
        python_callable=validate_data
    )
```

## Performance

### Optimization Tips

1. **Sample-based validation**: Use sampling for large datasets
2. **Partitioning**: Validate by partition for incremental data
3. **Caching**: Cache expectation results
4. **Parallel execution**: Run independent validations in parallel

### Sampling

```python
batch.get_expectation_suite(
    validation_mode="SHARED"
).validate(
    sampling_method="sample",
    sampling_kwargs={"n": 10000}
)
```

## Testing

```bash
# Unit tests
pytest tests/unit/

# Integration tests
pytest tests/integration/

# Full validation suite
pytest tests/suite/ -v
```

## Troubleshooting

### Common Issues

**Issue**: Connection timeout
**Solution**: Increase timeout in datasource config

**Issue**: Memory errors on large datasets
**Solution**: Use batch validation with sampling

**Issue**: False positives
**Solution**: Adjust expectation thresholds or use custom logic

## Extension Ideas

- [ ] Add ML-based anomaly detection
- [ ] Implement data drift monitoring
- [ ] Create custom expectation templates
- [ ] Build data quality dashboard
- [ ] Add automated expectation suggestions

## License

MIT

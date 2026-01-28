# Data Warehouse Project

Modern analytics engineering project using dbt (data build tool) for transforming data in the warehouse. This project demonstrates SQL-based transformations, incremental models, testing, and documentation.

## Architecture

```
┌─────────────────┐     ┌─────────────────┐     ┌─────────────────┐
│   Raw Tables    │────▶│  Staging Models │────▶│  marts Models   │
│                 │     │                 │     │                 │
│ • source_sales  │     │ • stg_orders    │     │ • fct_orders    │
│ • source_customers│   │ • stg_customers │     │ • dim_customers │
│ • source_products│   │ • stg_products  │     │ • int_...       │
└─────────────────┘     └─────────────────┘     └─────────────────┘
```

## Features

- 🏗️ **Modular Design**: Staging, intermediate, and marts layers
- 🔄 **Incremental Models**: Efficient processing of new data
- ✅ **Data Testing**: Schema and data quality tests
- 📚 **Documentation**: Auto-generated documentation
- 📊 **Metrics**: Business metrics with definitions
- 🧪 **Seeds**: Reference data for testing
- 🔌 **Packages**: Community package integration

## Technology Stack

- **dbt Core**: Transformation framework
- **Snowflake/BigQuery/PostgreSQL**: Target warehouse
- **SQL**: Transformation language
- **YAML**: Configuration

## Project Structure

```
02-data-warehouse/
├── models/
│   ├── staging/          # Raw to staging transformations
│   │   ├── stg_customers.sql
│   │   ├── stg_products.sql
│   │   ├── stg_orders.sql
│   │   └── _sources.yml  # Source definitions
│   ├── intermediate/     # Intermediate transformations
│   │   ├── int_customer_metrics.sql
│   │   ├── int_product_affinity.sql
│   │   └── int_sales_by_date.sql
│   └── marts/            # Final business layer
│       ├── core/         # Core facts and dimensions
│       │   ├── fct_orders.sql
│       │   ├── dim_customers.sql
│       │   └── dim_products.sql
│       └── finance/      # Domain-specific models
│           ├── fct_revenue.sql
│           └── fct_profit.sql
├── seeds/               # Static reference data
│   ├── country_codes.csv
│   └── product_categories.csv
├── tests/               # Custom tests
│   └── schema_tests.yml
├── macros/              # Custom SQL macros
│   ├── currency_conversion.sql
│   └── date_trunc.sql
├── analyses/            # Ad-hoc analysis SQL
│   └── customer_segmentation_analysis.sql
├── snapshots/           # Change data capture
│   └── snap_customers.sql
├── dbt_project.yml      # Project configuration
├── profiles/            # Warehouse connection profiles
│   └── profiles.yml
└── packages.yml         # Package dependencies
```

## Setup Instructions

### 1. Install dbt

```bash
# Using pip
pip install dbt-core
pip install dbt-postgres  # or dbt-snowflake, dbt-bigquery

# Using homebrew (macOS)
brew install dbt
```

### 2. Configure Profile

Edit `profiles/profiles.yml`:

```yaml
data_warehouse:
  target: dev
  outputs:
    dev:
      type: postgres
      host: localhost
      port: 5433
      user: admin
      pass: admin
      dbname: sales_dw
      schema: dbt_dev
      threads: 4
```

### 3. Initialize Project

```bash
cd 02-data-warehouse
dbt debug  # Verify connection
dbt seed   # Load seed data
dbt run    # Run models
dbt test   # Run tests
```

## dbt Commands

```bash
# Core commands
dbt run              # Run all models
dbt run --select stg_orders  # Run specific model
dbt run --full-refresh       # Recreate all models

# Testing
dbt test             # Run all tests
dbt test --select fct_orders

# Documentation
dbt docs generate    # Generate documentation
dbt docs serve       # Serve docs locally (port 8080)

# Seeds
dbt seed             # Load seed data
dbt seed --select country_codes

# Compilation
dbt compile          # Compile SQL without running

# Debugging
dbt debug            # Test database connection
dbt show             # Show compiled SQL

# Freshness
dbt source freshness # Check data freshness
```

## Model Layers

### Staging Layer

Cleans and renames source columns for consistency.

```sql
-- models/staging/stg_orders.sql
SELECT
    order_id,
    customer_id,
    product_id,
    order_date,
    quantity,
    unit_price,
    discount
FROM {{ source('raw', 'orders') }}
```

### Intermediate Layer

Performs business logic and aggregations.

```sql
-- models/intermediate/int_order_metrics.sql
WITH order_metrics AS (
    SELECT
        order_id,
        SUM(quantity * unit_price * (1 - discount)) AS gross_revenue,
        COUNT(DISTINCT product_id) AS product_count
    FROM {{ ref('stg_order_items') }}
    GROUP BY order_id
)
SELECT * FROM order_metrics
```

### Marts Layer

Final output for business consumption.

```sql
-- models/marts/core/fct_orders.sql
SELECT
    o.order_id,
    c.customer_key,
    p.product_key,
    o.order_date,
    om.gross_revenue,
    om.product_count
FROM {{ ref('stg_orders') }} o
LEFT JOIN {{ ref('dim_customers') }} c USING (customer_id)
LEFT JOIN {{ ref('dim_products') }} p USING (product_id)
LEFT JOIN {{ ref('int_order_metrics') }} om USING (order_id)
```

## Testing

### Built-in Tests

```yaml
# models/staging/schema.yml
version: 2

models:
  - name: stg_orders
    columns:
      - name: order_id
        tests:
          - unique
          - not_null

      - name: order_date
        tests:
          - not_null

      - name: quantity
        tests:
          - not_null
          - relationships:
              to: ref('stg_products')
              field: product_id
```

### Custom Tests

```sql
-- tests/assert_positive_quantity.sql
SELECT *
FROM {{ ref('stg_orders') }}
WHERE quantity < 0
```

## Incremental Models

Process only new/changed data efficiently.

```sql
-- models/marts/core/fct_orders.sql
{{ config(
    materialized='incremental',
    incremental_strategy='delete+insert',
    unique_key='order_id'
) }}

SELECT * FROM {{ source('raw', 'new_orders') }}

{% if is_incremental() %}
    WHERE order_date > (SELECT MAX(order_date) FROM {{ this }})
{% endif %}
```

## Macros

Reusable SQL logic.

```sql
-- macros/currency_conversion.sql
{% macro convert_currency(amount, from_currency, to_currency) %}
    ({% if from_currency == to_currency %}
        {{ amount }}
    {% else %}
        {{ amount }} * {{ ref('exchange_rates') }}.rate
    {% endif %})
{% endmacro %}
```

## Documentation

Every model should include:

```sql
-- models/staging/stg_orders.sql
{{
    config(
        materialized='table',
        tags=['staging', 'hourly']
    )
}}

/**
  Orders staging table

  This model cleanses raw order data and standardizes column names.
  It joins order headers with line items to create a denormalized view.

  Processed: Hourly
  Owner: data-team@company.com
*/
```

## Packages

Install community packages in `packages.yml`:

```yaml
packages:
  - package: dbt-labs/dbt_utils
    version: 1.0.0
  - package: calogica/dbt_expectations
    version: 0.9.0
  - package: calogica/dbt_date
    version: 0.7.0
```

Then run:

```bash
dbt deps
```

## Snapshots

Track slowly changing dimensions.

```sql
-- snapshots/snap_customers.sql
{% snapshot snap_customers %}
{{
    config(
      target_schema='snapshots',
      unique_key='customer_id',
      strategy='timestamp',
      updated_at='updated_at'
    )
}}

SELECT * FROM {{ ref('stg_customers') }}

{% endsnapshot %}
```

## Best Practices

1. **Source names**: Use descriptive source names
2. **Column names**: Follow snake_case convention
3. **Tests**: Add tests for all critical columns
4. **Documentation**: Document every model
5. **Incremental**: Use incremental models for large tables
6. **Tags**: Tag models by domain and refresh frequency
7. **Cleanup**: Remove unused code and models

## Performance Tips

- Use `unique_key` for incremental models
- Filter data in source where possible
- Create appropriate indexes
- Use `distkey` and `sortkey` for Snowflake
- Partition large tables by date

## Troubleshooting

### Connection Issues

```bash
dbt debug  # Check connection details
```

### Model Failures

```bash
dbt run --select failing_model --full-refresh
```

### Test Failures

```bash
dbt test --select failing_test --verbose
```

## Extension Ideas

- [ ] Add dbt package for data quality (dbt_expectations)
- [ ] Implement CDC using snapshots
- [ ] Add custom materializations
- [ ] Set up CI/CD with GitHub Actions
- [ ] Add performance monitoring

## License

MIT

"""
Sales ETL Pipeline DAG

Orchestrates the daily extraction, transformation, and loading of sales data.
Runs daily at 2 AM UTC.
"""
from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.postgres.operators.postgres import PostgresOperator
from airflow.providers.http.sensors.http import HttpSensor
from airflow.models import Variable
import sys
import os

# Add scripts directory to path
sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..', 'scripts'))

from extract import extract_api_data, extract_csv_data, extract_db_data
from transform import clean_sales_data, aggregate_sales, calculate_kpis
from load import load_to_postgres, save_to_parquet
from utils import get_db_connection, log_pipeline_run

# Default arguments
default_args = {
    'owner': 'data-engineering',
    'depends_on_past': False,
    'start_date': datetime(2024, 1, 1),
    'email_on_failure': True,
    'email_on_retry': False,
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
    'catchup': False,
}

# Create DAG
dag = DAG(
    'sales_etl_pipeline',
    default_args=default_args,
    description='Extract, transform, and load sales data',
    schedule_interval='0 2 * * *',  # Daily at 2 AM UTC
    tags=['etl', 'sales', 'daily'],
    max_active_runs=1,
)


# Task 1: Check if API is available
check_api = HttpSensor(
    task_id='check_sales_api',
    http_conn_id='sales_api',
    endpoint='api/health',
    poke_interval=60,
    timeout=300,
    mode='poke',
    dag=dag,
)


# Task 2: Extract data from API
def extract_from_api(**context):
    execution_date = context['logical_date']
    date_str = execution_date.strftime('%Y-%m-%d')

    data = extract_api_data(
        endpoint=f'/api/sales?date={date_str}',
        conn_id='sales_api'
    )

    # Save to intermediate location
    output_path = f'/tmp/airflow/api_sales_{date_str}.parquet'
    data.to_parquet(output_path, index=False)

    context['task_instance'].xcom_push(key='api_data_path', value=output_path)
    return output_path


extract_api_task = PythonOperator(
    task_id='extract_from_api',
    python_callable=extract_from_api,
    dag=dag,
)


# Task 3: Extract data from CSV files
def extract_from_csv(**context):
    execution_date = context['logical_date']
    date_str = execution_date.strftime('%Y-%m-%d')

    data = extract_csv_data(
        directory='/data/raw/sales',
        pattern=f'sales_{date_str}*.csv'
    )

    if not data.empty:
        output_path = f'/tmp/airflow/csv_sales_{date_str}.parquet'
        data.to_parquet(output_path, index=False)
        context['task_instance'].xcom_push(key='csv_data_path', value=output_path)
        return output_path
    else:
        context['task_instance'].xcom_push(key='csv_data_path', value=None)
        return None


extract_csv_task = PythonOperator(
    task_id='extract_from_csv',
    python_callable=extract_from_csv,
    dag=dag,
)


# Task 4: Extract from source database
def extract_from_database(**context):
    execution_date = context['logical_date']
    date_str = execution_date.strftime('%Y-%m-%d')

    query = f"""
    SELECT
        order_id,
        customer_id,
        product_id,
        quantity,
        unit_price,
        discount,
        order_date,
        ship_date,
        store_id
    FROM source.sales_transactions
    WHERE DATE(order_date) = '{date_str}'
    """

    data = extract_db_data(query=query, conn_id='source_db')

    if not data.empty:
        output_path = f'/tmp/airflow/db_sales_{date_str}.parquet'
        data.to_parquet(output_path, index=False)
        context['task_instance'].xcom_push(key='db_data_path', value=output_path)
        return output_path
    else:
        context['task_instance'].xcom_push(key='db_data_path', value=None)
        return None


extract_db_task = PythonOperator(
    task_id='extract_from_database',
    python_callable=extract_from_database,
    dag=dag,
)


# Task 5: Merge and clean data
def merge_and_clean(**context):
    ti = context['task_instance']

    # Get data paths from XCom
    api_path = ti.xcom_pull(key='api_data_path', task_ids='extract_from_api')
    csv_path = ti.xcom_pull(key='csv_data_path', task_ids='extract_from_csv')
    db_path = ti.xcom_pull(key='db_data_path', task_ids='extract_from_database')

    import pandas as pd

    # Load all data
    dfs = []
    if api_path and os.path.exists(api_path):
        dfs.append(pd.read_parquet(api_path))
    if csv_path and os.path.exists(csv_path):
        dfs.append(pd.read_parquet(csv_path))
    if db_path and os.path.exists(db_path):
        dfs.append(pd.read_parquet(db_path))

    if not dfs:
        raise ValueError("No data extracted from any source")

    # Combine all data
    combined_data = pd.concat(dfs, ignore_index=True)

    # Clean data
    cleaned_data = clean_sales_data(
        df=combined_data,
        remove_duplicates=True,
        handle_nulls='mean',
        standardize_columns=True
    )

    # Save cleaned data
    execution_date = context['logical_date']
    date_str = execution_date.strftime('%Y-%m-%d')
    output_path = f'/tmp/airflow/cleaned_sales_{date_str}.parquet'
    cleaned_data.to_parquet(output_path, index=False)

    context['task_instance'].xcom_push(key='cleaned_data_path', value=output_path)
    context['task_instance'].xcom_push(key='record_count', value=len(cleaned_data))

    return output_path


merge_clean_task = PythonOperator(
    task_id='merge_and_clean',
    python_callable=merge_and_clean,
    dag=dag,
)


# Task 6: Transform and aggregate
def transform_data(**context):
    ti = context['task_instance']
    data_path = ti.xcom_pull(key='cleaned_data_path', task_ids='merge_and_clean')

    import pandas as pd

    # Load cleaned data
    df = pd.read_parquet(data_path)

    # Apply transformations
    transformed_df = calculate_kpis(
        df=df,
        kpis=['total_revenue', 'average_order_value', 'customer_lifetime_value']
    )

    # Create aggregations
    daily_sales = aggregate_sales(
        df=transformed_df,
        group_by=['date', 'product_category', 'store_id'],
        aggregations={
            'revenue': 'sum',
            'quantity': 'sum',
            'orders': 'count'
        }
    )

    # Save transformed data
    execution_date = context['logical_date']
    date_str = execution_date.strftime('%Y-%m-%d')

    output_paths = {
        'transactions': f'/tmp/airflow/transactions_{date_str}.parquet',
        'daily_sales': f'/tmp/airflow/daily_sales_{date_str}.parquet'
    }

    df.to_parquet(output_paths['transactions'], index=False)
    daily_sales.to_parquet(output_paths['daily_sales'], index=False)

    for key, path in output_paths.items():
        context['task_instance'].xcom_push(key=f'{key}_path', value=path)

    return output_paths


transform_task = PythonOperator(
    task_id='transform_data',
    python_callable=transform_data,
    dag=dag,
)


# Task 7: Load to warehouse
def load_to_warehouse(**context):
    ti = context['task_instance']

    transactions_path = ti.xcom_pull(key='transactions_path', task_ids='transform_data')
    daily_sales_path = ti.xcom_pull(key='daily_sales_path', task_ids='transform_data')
    record_count = ti.xcom_pull(key='record_count', task_ids='merge_and_clean')

    import pandas as pd

    # Load transactions
    transactions_df = pd.read_parquet(transactions_path)

    # Load to fact table
    fact_result = load_to_postgres(
        df=transactions_df,
        table_name='fact_sales',
        conn_id='warehouse_db',
        if_exists='append',
        method='multi'
    )

    # Load daily sales aggregations
    daily_sales_df = pd.read_parquet(daily_sales_path)

    daily_result = load_to_postgres(
        df=daily_sales_df,
        table_name='fact_daily_sales',
        conn_id='warehouse_db',
        if_exists='replace',
        method='multi'
    )

    # Log pipeline run
    log_pipeline_run(
        pipeline_name='sales_etl',
        status='success',
        records_processed=record_count,
        metadata={
            'fact_loaded': fact_result,
            'daily_loaded': daily_result
        }
    )

    return {
        'fact_records': fact_result,
        'daily_records': daily_result
    }


load_task = PythonOperator(
    task_id='load_to_warehouse',
    python_callable=load_to_warehouse,
    dag=dag,
)


# Task 8: Update statistics
update_stats = PostgresOperator(
    task_id='update_statistics',
    postgres_conn_id='warehouse_db',
    sql="""
    -- Analyze tables for query optimization
    ANALYZE fact_sales;
    ANALYZE fact_daily_sales;
    ANALYZE dim_customer;
    ANALYZE dim_product;

    -- Update materialized views
    REFRESH MATERIALIZED VIEW mv_sales_summary;
    REFRESH MATERIALIZED VIEW mv_customer_segments;
    """,
    dag=dag,
)


# Task 9: Data quality checks
def data_quality_checks(**context):
    """Run data quality checks on loaded data"""
    from sqlalchemy import create_engine, text

    conn_id = 'warehouse_db'
    engine = get_db_connection(conn_id)

    issues = []

    with engine.connect() as conn:
        # Check 1: No null revenue
        result = conn.execute(text("""
            SELECT COUNT(*) as count
            FROM fact_sales
            WHERE revenue IS NULL OR revenue <= 0
        """))
        null_revenue = result.fetchone()[0]
        if null_revenue > 0:
            issues.append(f"Found {null_revenue} records with null/zero revenue")

        # Check 2: No orphaned foreign keys
        result = conn.execute(text("""
            SELECT COUNT(DISTINCT fs.customer_id) as count
            FROM fact_sales fs
            LEFT JOIN dim_customer dc ON fs.customer_id = dc.customer_id
            WHERE dc.customer_id IS NULL
        """))
        orphan_customers = result.fetchone()[0]
        if orphan_customers > 0:
            issues.append(f"Found {orphan_customers} orphaned customer references")

        # Check 3: Daily sales record count
        result = conn.execute(text("""
            SELECT COUNT(*) as count
            FROM fact_daily_sales
            WHERE date = CURRENT_DATE
        """))
        daily_count = result.fetchone()[0]
        if daily_count == 0:
            issues.append("No daily sales records for today")

    if issues:
        raise ValueError(f"Data quality issues found: {'; '.join(issues)}")

    return "All data quality checks passed"


quality_check_task = PythonOperator(
    task_id='data_quality_checks',
    python_callable=data_quality_checks,
    dag=dag,
)


# Define task dependencies
check_api >> [extract_api_task, extract_csv_task, extract_db_task]
[extract_api_task, extract_csv_task, extract_db_task] >> merge_clean_task
merge_clean_task >> transform_task
transform_task >> load_task
load_task >> [update_stats, quality_check_task]

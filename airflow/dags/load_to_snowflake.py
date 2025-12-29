from airflow import DAG
from airflow.providers.snowflake.operators.snowflake import SnowflakeOperator
from datetime import datetime, timedelta

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'start_date': datetime(2025, 1, 1),
    'retries': 1,
    'retry_delay': timedelta(minutes=5)
}

S3_BUCKET = 'retail-lakehouse-hamza-2025'
S3_GOLD_PATH = f's3://{S3_BUCKET}/gold/'

REFRESH_STAGE_SQL = """
CREATE OR REPLACE STAGE RETAIL_DB.ANALYTICS.MY_S3_STAGE
  URL = '{{ params.s3_path }}'
  CREDENTIALS = (
    AWS_KEY_ID = '{{ conn.aws_default.login }}',
    AWS_SECRET_KEY = '{{ conn.aws_default.password }}'
  )
  FILE_FORMAT = (TYPE = 'PARQUET' COMPRESSION = 'SNAPPY');
"""

LOAD_FACT_ORDERS_SQL = """
CREATE TABLE IF NOT EXISTS RETAIL_DB.ANALYTICS.FACT_ORDERS (
    ORDER_ID STRING,
    CUSTOMER_ID STRING,
    PURCHASE_DATE DATE,
    DELIVERY_DAYS INT,
    LATE_FLAG INT,
    ORDER_TOTAL FLOAT
);

TRUNCATE TABLE IF EXISTS RETAIL_DB.ANALYTICS.FACT_ORDERS;

COPY INTO RETAIL_DB.ANALYTICS.FACT_ORDERS
  FROM @RETAIL_DB.ANALYTICS.MY_S3_STAGE/fact_orders/
  MATCH_BY_COLUMN_NAME = CASE_INSENSITIVE
  PATTERN = '.*\\.parquet'
  ON_ERROR = 'CONTINUE';
"""

LOAD_DIM_CUSTOMERS_SQL = """
CREATE TABLE IF NOT EXISTS RETAIL_DB.ANALYTICS.DIM_CUSTOMERS (
    CUSTOMER_ID STRING,
    CUSTOMER_UNIQUE_ID STRING,
    CUSTOMER_CITY STRING,
    CUSTOMER_STATE STRING,
    STATE_RANK INT
);

TRUNCATE TABLE IF EXISTS RETAIL_DB.ANALYTICS.DIM_CUSTOMERS;

COPY INTO RETAIL_DB.ANALYTICS.DIM_CUSTOMERS
  FROM @RETAIL_DB.ANALYTICS.MY_S3_STAGE/dim_customers/
  MATCH_BY_COLUMN_NAME = CASE_INSENSITIVE
  PATTERN = '.*\\.parquet'
  ON_ERROR = 'CONTINUE';
"""

VALIDATE_LOAD_SQL = """
SELECT 
    'FACT_ORDERS' AS table_name, 
    COUNT(*) AS row_count 
FROM RETAIL_DB.ANALYTICS.FACT_ORDERS
UNION ALL
SELECT 
    'DIM_CUSTOMERS' AS table_name, 
    COUNT(*) AS row_count 
FROM RETAIL_DB.ANALYTICS.DIM_CUSTOMERS;
"""

with DAG(
    '03_load_to_snowflake',
    default_args=default_args,
    description='Load transformed data from S3 gold layer to Snowflake',
    schedule_interval='@daily',
    catchup=False,
    tags=['snowflake', 'etl']
) as dag:

    # Task 1: Refresh external stage with current S3 path
    refresh_stage = SnowflakeOperator(
        task_id='refresh_s3_stage',
        snowflake_conn_id='snowflake_default',
        sql=REFRESH_STAGE_SQL,
        params={'s3_path': S3_GOLD_PATH}
    )

    # Task 2: Load fact_orders from S3 to Snowflake
    load_fact_orders = SnowflakeOperator(
        task_id='load_fact_orders',
        snowflake_conn_id='snowflake_default',
        sql=LOAD_FACT_ORDERS_SQL
    )

    # Task 3: Load dim_customers from S3 to Snowflake
    load_dim_customers = SnowflakeOperator(
        task_id='load_dim_customers',
        snowflake_conn_id='snowflake_default',
        sql=LOAD_DIM_CUSTOMERS_SQL
    )

    # Task 4: Validate data was loaded correctly
    validate_load = SnowflakeOperator(
        task_id='validate_load',
        snowflake_conn_id='snowflake_default',
        sql=VALIDATE_LOAD_SQL
    )

    # Define task dependencies
    refresh_stage >> [load_fact_orders, load_dim_customers] >> validate_load

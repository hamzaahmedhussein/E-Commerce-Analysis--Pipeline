from airflow import DAG 
from airflow.operators.python import PythonOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.providers.amazon.aws.hooks.s3 import S3Hook
import pandas as pd
from datetime import datetime, timedelta
import os

BUCKET_NAME = 'retail-lakehouse-hamza-2025' 

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'start_date': datetime(2025, 4, 1),
    'retries': 1,
    'retry_delay': timedelta(minutes=5)
}

def extract_and_upload_to_s3(table_name, **kwargs):
    print(f"Extracting table: {table_name}")

    pg_hook = PostgresHook(postgres_conn_id='postgres_default')
    conn = pg_hook.get_conn()

    sql_query = f"SELECT * FROM {table_name}"
    df = pd.read_sql(sql_query, conn)

    local_filename = f"/tmp/{table_name}.csv"
    df.to_csv(local_filename, index=False)

    s3_hook = S3Hook(aws_conn_id="aws_default")
    s3_key = f"raw/{table_name}/{table_name}.csv"

    s3_hook.load_file(
        filename=local_filename,
        key=s3_key,
        bucket_name=BUCKET_NAME,
        replace=True
    )

    os.remove(local_filename)

with DAG(
    '01_ingest_postgres_to_s3',
    default_args=default_args,
    schedule_interval='@daily',
    catchup=False
) as dag:

    tables_to_extract = ['orders', 'customers', 'order_items', 'products']

    for table in tables_to_extract:
        PythonOperator(
            task_id=f'extract_{table}',
            python_callable=extract_and_upload_to_s3,
            op_kwargs={'table_name': table}
        )

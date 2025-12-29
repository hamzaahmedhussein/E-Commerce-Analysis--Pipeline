from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.hooks.base import BaseHook
from datetime import datetime, timedelta
import os

default_args = {
    'owner': 'airflow',
    'start_date': datetime(2023, 1, 1),
    'retries': 1,
    'retry_delay': timedelta(minutes=2)
}

def run_spark_job(**context):
    """Run PySpark transformation job directly using PySpark library"""
    import sys
    
    try:
        aws_conn = BaseHook.get_connection('aws_default')
        os.environ['AWS_ACCESS_KEY_ID'] = aws_conn.login
        os.environ['AWS_SECRET_ACCESS_KEY'] = aws_conn.password
    except Exception as e:
        print(f"Warning: Could not get AWS credentials from connection: {e}")
    
    os.environ['JAVA_HOME'] = '/usr/lib/jvm/java-17-openjdk-amd64'
    
    sys.path.insert(0, '/opt/airflow/dags/scripts')
    from process_data import process_data
    
    print("Starting PySpark transformation job...")
    process_data()
    print("PySpark transformation completed successfully!")

with DAG('02_transform_data',
         default_args=default_args,
         description='Run PySpark transformation on S3 data',
         schedule_interval='@daily',
         catchup=False,
         tags=['spark', 'etl']) as dag:

    transform_job = PythonOperator(
        task_id='process_retail_data',
        python_callable=run_spark_job,
        provide_context=True
    )
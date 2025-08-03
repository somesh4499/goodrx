from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime
import logging

# Define default args
default_args = {
    'owner': 'airflow',
    'start_date': datetime(2023, 1, 1),
    'retries': 1,
}

# Define Python functions
def extract():
    logging.info("Extracting data...")
    # Simulated extract
    return {"name": "Alice", "age": 30}

def transform(**context):
    data = context['ti'].xcom_pull(task_ids='extract_task')
    logging.info(f"Transforming data: {data}")
    data["age"] += 5
    return data

def load(**context):
    transformed_data = context['ti'].xcom_pull(task_ids='transform_task')
    logging.info(f"Loading data: {transformed_data}")
    # Here, you'd write to a DB or storage
    return "Load successful"

# Define DAG
with DAG(
    dag_id='simple_etl_dag',
    default_args=default_args,
    schedule_interval='@daily',
    catchup=False,
    description='A simple ETL DAG example',
    tags=['example', 'etl'],
) as dag:

    extract_task = PythonOperator(
        task_id='extract_task',
        python_callable=extract,
    )

    transform_task = PythonOperator(
        task_id='transform_task',
        python_callable=transform,
        provide_context=True,
    )

    load_task = PythonOperator(
        task_id='load_task',
        python_callable=load,
        provide_context=True,
    )

    # Set task dependencies
    extract_task >> transform_task >> load_task

from datetime import datetime, timedelta
import sys

from airflow import DAG
from airflow.operators.python import PythonOperator

# Layihə qovluğu (Airflow-un içindən src-ni tapmaq üçün)
PROJECT_DIR = "/opt/airflow/project"
sys.path.insert(0, f"{PROJECT_DIR}/src")


def run_extract(ds, **_):
    from extract import extract_day
    for _items in extract_day(ds):
        pass


def run_transform(ds, **_):
    from transform import transform_day
    transform_day(ds)


def run_load(ds, **_):
    from load import load_day
    load_day(ds)


with DAG(
    dag_id="sensor_pipeline",
    start_date=datetime(2026, 11, 1),
    schedule="@daily",
    catchup=False,
    default_args={"retries": 2, "retry_delay": timedelta(seconds=10)},
) as dag:
    extract = PythonOperator(task_id="extract", python_callable=run_extract)
    transform = PythonOperator(task_id="transform", python_callable=run_transform)
    load = PythonOperator(task_id="load", python_callable=run_load)

    extract >> transform >> load
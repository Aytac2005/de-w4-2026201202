import os
import sys
from datetime import datetime, timedelta

from airflow import DAG

try:
    from airflow.providers.standard.operators.python import PythonOperator
except ImportError:
    from airflow.operators.python import PythonOperator

PROJECT_DIR = "/workspaces/de-w4-2026201202"
sys.path.insert(0, f"{PROJECT_DIR}/src")


def run_extract(ds, **_):
    os.chdir(PROJECT_DIR)
    from extract import extract_day
    for _items in extract_day(ds):
        pass


def run_transform(ds, **_):
    os.chdir(PROJECT_DIR)
    from transform import transform_day
    transform_day(ds)


def run_load(ds, **_):
    os.chdir(PROJECT_DIR)
    from load import load_day
    load_day(ds)


with DAG(
    dag_id="sensor_pipeline",
    start_date=datetime(2026, 11, 1),
    end_date=datetime(2026, 11, 7),
    schedule="@daily",
    catchup=True,
    max_active_runs=1,
    default_args={"retries": 2, "retry_delay": timedelta(seconds=10)},
) as dag:
    extract = PythonOperator(task_id="extract", python_callable=run_extract)
    transform = PythonOperator(task_id="transform", python_callable=run_transform)
    load = PythonOperator(task_id="load", python_callable=run_load)

    extract >> transform >> load
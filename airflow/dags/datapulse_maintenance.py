"""Platform maintenance DAG: dataset retention and freshness metrics (hourly)."""
import os
from datetime import datetime, timedelta

import requests
from airflow import DAG
from airflow.operators.python import PythonOperator

API = os.environ.get("DATAPULSE_API", "http://api:8000/api")
HEADERS = {"Authorization": f"Bearer {os.environ.get('DATAPULSE_SERVICE_TOKEN', 'dev-service-token')}"}


def call(path, method="post"):
    r = getattr(requests, method)(f"{API}{path}", headers=HEADERS, timeout=300)
    r.raise_for_status()
    print(r.json())


with DAG("datapulse_maintenance", schedule="@hourly", start_date=datetime(2026, 1, 1), catchup=False, tags=["datapulse", "platform"],
         default_args={"retries": 2, "retry_delay": timedelta(minutes=2)}) as dag:
    retention = PythonOperator(task_id="apply_retention", python_callable=call, op_args=["/internal/maintenance/retention"])
    freshness = PythonOperator(task_id="record_freshness", python_callable=call, op_args=["/internal/freshness", "get"])
    retention >> freshness

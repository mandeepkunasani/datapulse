"""Generates one Airflow DAG per DataPulse batch pipeline.

Pipeline definitions (schedule, retries, stages) come from the DataPulse API, so pipelines created
from templates in the UI appear here automatically (Airflow re-parses this file every ~30s).
Each stage is a separate task that calls the DataPulse API; Airflow handles scheduling, retries,
dependencies and history, while DataPulse records stage logs, row counts and quality.
"""
import os
from datetime import datetime, timedelta

import requests
from airflow import DAG
from airflow.operators.python import PythonOperator

API = os.environ.get("DATAPULSE_API", "http://api:8000/api")
HEADERS = {"Authorization": f"Bearer {os.environ.get('DATAPULSE_SERVICE_TOKEN', 'dev-service-token')}"}
PRESETS = {"@every_15m": "*/15 * * * *", "@every_5m": "*/5 * * * *"}


def _specs():
    try:
        r = requests.get(f"{API}/internal/pipelines", headers=HEADERS, timeout=10)
        r.raise_for_status()
        return r.json()
    except Exception as e:  # API not up yet: no DAGs this parse cycle
        print(f"DataPulse API unavailable: {e}")
        return []


def start_run(pipeline_id, **ctx):
    conf = (ctx.get("dag_run").conf or {}) if ctx.get("dag_run") else {}
    if conf.get("run_id"):  # triggered from the DataPulse UI, which already created the run
        return conf["run_id"]
    r = requests.post(f"{API}/internal/pipelines/{pipeline_id}/runs", headers=HEADERS, timeout=30)
    r.raise_for_status()
    return r.json()["run_id"]


def run_stage(stage, **ctx):
    run_id = ctx["ti"].xcom_pull(task_ids="start_run")
    r = requests.post(f"{API}/internal/runs/{run_id}/stages/{stage}", headers=HEADERS, timeout=1800)
    if r.status_code >= 400:
        raise RuntimeError(f"stage {stage} failed: {r.text[:500]}")
    print(r.json())


def on_failure(ctx):
    run_id = ctx["ti"].xcom_pull(task_ids="start_run")
    if run_id:
        requests.post(f"{API}/internal/runs/{run_id}/fail", headers=HEADERS, json={"error": f"Airflow task {ctx['ti'].task_id} failed after retries: {ctx.get('exception')}"}, timeout=10)


for spec in _specs():
    dag = DAG(
        dag_id=spec["dag_id"],
        description=f"DataPulse: {spec['name']} — {spec.get('description', '')}"[:200],
        schedule=PRESETS.get(spec["schedule"], spec["schedule"]) if spec.get("schedule") else None,
        start_date=datetime(2026, 1, 1),
        catchup=False,
        max_active_runs=1,
        is_paused_upon_creation=not spec.get("active", True),
        tags=["datapulse", f"ws{spec['workspace_id']}"],
        default_args={"retries": spec["retries"], "retry_delay": timedelta(seconds=spec["retry_delay_s"]), "on_failure_callback": on_failure, "owner": "datapulse"},
    )
    with dag:
        prev = PythonOperator(task_id="start_run", python_callable=start_run, op_kwargs={"pipeline_id": spec["id"]})
        for stage in spec["stages"]:
            t = PythonOperator(task_id=stage, python_callable=run_stage, op_kwargs={"stage": stage})
            prev >> t
            prev = t
    globals()[spec["dag_id"]] = dag

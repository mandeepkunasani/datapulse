"""Airflow REST API client. DAGs themselves are generated in airflow/dags/datapulse_factory.py from
pipeline definitions served by /api/internal/pipelines."""
import httpx

from ..config import get_settings
from ..models import Pipeline, PipelineRun
from .schema import safe_ident

settings = get_settings()


def dag_id(p: Pipeline) -> str:
    return f"dp_ws{p.workspace_id}_{safe_ident(p.name)}"


def _client() -> httpx.Client:
    return httpx.Client(base_url=settings.airflow_url.rstrip("/") + "/api/v1", auth=(settings.airflow_user, settings.airflow_password), timeout=10)


def trigger_dag(p: Pipeline, run: PipelineRun) -> str:
    with _client() as c:
        did = dag_id(p)
        c.patch(f"/dags/{did}", json={"is_paused": False})
        r = c.post(f"/dags/{did}/dagRuns", json={"dag_run_id": f"datapulse_run_{run.id}", "conf": {"run_id": run.id}})
        r.raise_for_status()
        return r.json()["dag_run_id"]


def dag_status(p: Pipeline, limit: int = 5) -> dict:
    with _client() as c:
        did = dag_id(p)
        d = c.get(f"/dags/{did}")
        if d.status_code == 404:
            return {"dag_id": did, "exists": False}
        runs = c.get(f"/dags/{did}/dagRuns", params={"order_by": "-execution_date", "limit": limit}).json().get("dag_runs", [])
        out = []
        for r in runs:
            tis = c.get(f"/dags/{did}/dagRuns/{r['dag_run_id']}/taskInstances").json().get("task_instances", [])
            out.append({"dag_run_id": r["dag_run_id"], "state": r["state"], "start": r.get("start_date"), "end": r.get("end_date"),
                        "tasks": [{"task_id": t["task_id"], "state": t["state"], "try_number": t.get("try_number"), "duration": t.get("duration")} for t in tis]})
        dj = d.json()
        return {"dag_id": did, "exists": True, "is_paused": dj.get("is_paused"), "schedule": dj.get("schedule_interval"), "runs": out}


def health() -> dict:
    if not settings.airflow_url:
        return {"status": "not_configured", "detail": "Local scheduler in use"}
    try:
        r = httpx.get(settings.airflow_url.rstrip("/") + "/health", timeout=4).json()
        ok = r.get("scheduler", {}).get("status") == "healthy"
        return {"status": "healthy" if ok else "degraded", "scheduler": r.get("scheduler"), "metadatabase": r.get("metadatabase")}
    except Exception as e:
        return {"status": "down", "error": type(e).__name__}

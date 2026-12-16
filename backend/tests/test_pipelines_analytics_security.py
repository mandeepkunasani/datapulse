import time

import pytest
from sqlalchemy import select

from app.models import Dataset, Notification, Pipeline, PipelineRun, Source
from app.services import pipelines as pl

SVC = {"Authorization": "Bearer svc-test"}


def _wait_run(client, h, rid, timeout=30):
    for _ in range(timeout * 10):
        r = client.get(f"/api/runs/{rid}", headers=h).json()
        if r["status"] in ("success", "failed"):
            return r
        time.sleep(0.1)
    raise AssertionError("run did not finish")


def test_seeded_batch_pipelines_produced_real_data(client, viewer_h):
    runs = client.get("/api/runs", headers=viewer_h).json()
    assert {r["pipeline"] for r in runs if r["status"] == "success"} >= {"Daily sales ETL", "Web sessions batch", "IoT sensor quality"}
    ds = {f"{d['zone']}.{d['name']}": d for d in client.get("/api/datasets", headers=viewer_h).json()}
    assert ds["curated.sales_orders"]["row_count"] > 1000 and ds["curated.sales_orders"]["partitions"]
    assert ds["quarantine.iot_hourly_quarantine"]["row_count"] > 0  # faulty sensor readings quarantined
    sales = client.get(f"/api/datasets/{ds['curated.sales_orders']['id']}/preview?limit=5", headers=viewer_h).json()
    assert {"revenue", "product_name", "tier", "order_date"} <= set(sales["columns"])


def test_run_detail_has_all_stage_logs(client, viewer_h):
    rid = next(r["id"] for r in client.get("/api/runs", headers=viewer_h).json() if r["pipeline"] == "Daily sales ETL")
    run = client.get(f"/api/runs/{rid}", headers=viewer_h).json()
    assert [s["stage"] for s in run["stage_logs"]] == pl.STAGES
    assert all(s["status"] == "success" and s["ms"] is not None for s in run["stage_logs"])
    assert run["quality"]["score"] > 90


def test_manual_run_and_conflict(client, eng_h, viewer_h):
    pid = next(p["id"] for p in client.get("/api/pipelines", headers=eng_h).json() if p["name"] == "Web sessions batch")
    assert client.post(f"/api/pipelines/{pid}/run", headers=viewer_h).status_code == 403
    r = client.post(f"/api/pipelines/{pid}/run", headers=eng_h)
    assert r.status_code == 202
    done = _wait_run(client, eng_h, r.json()["id"])
    assert done["status"] == "success"


def test_stop_on_failure_creates_alert_and_quarantine_mode_continues(client, eng_h, db):
    src_id = db.scalar(select(Source.id).where(Source.name == "IoT sensors"))
    body = {"name": "Strict IoT", "mode": "batch", "source_id": src_id, "target_dataset": "strict_iot", "failure_action": "stop", "retries": 0,
            "quality_rules": [{"type": "range", "column": "temperature_c", "params": {"min": -20, "max": 60}, "when": "before_transform"}]}
    p = client.post("/api/pipelines", json=body, headers=eng_h).json()
    run = _wait_run(client, eng_h, client.post(f"/api/pipelines/{p['id']}/run", headers=eng_h).json()["id"])
    assert run["status"] == "failed" and "stop" in run["error"]
    assert any(s["stage"] == "validate" and s["status"] == "failed" for s in run["stage_logs"])
    assert db.scalar(select(Notification).where(Notification.title.contains("Strict IoT")))
    body.update(name="Lenient IoT", target_dataset="lenient_iot", failure_action="quarantine")
    p2 = client.post("/api/pipelines", json=body, headers=eng_h).json()
    run2 = _wait_run(client, eng_h, client.post(f"/api/pipelines/{p2['id']}/run", headers=eng_h).json()["id"])
    assert run2["status"] == "success" and run2["records_quarantined"] > 0


def test_local_retry_recovers_from_transient_failure(db, monkeypatch):
    p = db.scalar(select(Pipeline).where(Pipeline.name == "IoT sensor quality"))
    p.retries, p.retry_delay_s = 2, 0
    db.commit()
    real = pl.STAGE_FUNCS["transform"]
    calls = {"n": 0}

    def flaky(db_, p_, run_):
        calls["n"] += 1
        if calls["n"] == 1:
            raise ConnectionError("object store hiccup")
        return real(db_, p_, run_)

    monkeypatch.setitem(pl.STAGE_FUNCS, "transform", flaky)
    run = pl.create_run(db, p, "manual")
    pl.execute_run(run.id, sleep=lambda s: None)
    db.expire_all()
    run = db.get(PipelineRun, run.id)
    assert run.status == "success" and run.attempt == 2


def test_airflow_style_stage_execution_and_task_retry(client, db, monkeypatch):
    """Simulates the Airflow DAG: create run, call each stage task, fail once, retry the task, finish."""
    pid = next(p["id"] for p in client.get("/api/internal/pipelines", headers=SVC).json() if p["name"] == "Daily sales ETL")
    assert client.get("/api/internal/pipelines").status_code == 401
    rid = client.post(f"/api/internal/pipelines/{pid}/runs", headers=SVC).json()["run_id"]
    real = pl.STAGE_FUNCS["load"]
    state = {"failed": False}

    def fail_once(*a):
        if not state["failed"]:
            state["failed"] = True
            raise TimeoutError("minio timeout")
        return real(*a)

    monkeypatch.setitem(pl.STAGE_FUNCS, "load", fail_once)
    for stage in pl.STAGES:
        r = client.post(f"/api/internal/runs/{rid}/stages/{stage}", headers=SVC)
        if r.status_code == 500:  # Airflow would retry the task
            r = client.post(f"/api/internal/runs/{rid}/stages/{stage}", headers=SVC)
        assert r.status_code == 200, r.text
    run = db.get(PipelineRun, rid)
    db.refresh(run)
    assert run.status == "success" and run.orchestrator == "airflow"


def test_dag_factory_specs(client):
    specs = client.get("/api/internal/pipelines", headers=SVC).json()
    assert len(specs) >= 3 and all(s["dag_id"].startswith("dp_ws") for s in specs)
    assert all(s["stages"][0] == "extract" for s in specs)


def test_transformation_preview_and_versioning(client, eng_h):
    steps = [{"type": "filter", "conditions": [{"column": "category", "op": "eq", "value": "electronics"}]},
             {"type": "group_by", "keys": ["region"], "aggregations": [{"column": "revenue", "func": "sum", "alias": "rev"}]}]
    pv = client.post("/api/transformations/preview", json={"dataset": "curated.sales_orders", "steps": steps}, headers=eng_h).json()
    assert pv["columns"] == ["region", "rev"] and pv["trace"][0]["rows_out"] < pv["trace"][0]["rows_in"]
    t = client.post("/api/transformations", json={"name": "Electronics by region", "steps": steps}, headers=eng_h).json()
    t2 = client.put(f"/api/transformations/{t['id']}", json={"name": "Electronics by region", "steps": steps[:1]}, headers=eng_h).json()
    assert t2["version"] == 2 and t2["history_versions"] == [1]
    bad = client.post("/api/transformations/preview", json={"dataset": "curated.sales_orders", "steps": [{"type": "derive", "name": "x", "expression": "__import__('os')"}]}, headers=eng_h)
    assert bad.status_code == 422


# ---------------- analytics ----------------
def test_duckdb_query_and_history(client, analyst_h):
    r = client.post("/api/analytics/query", json={"sql": "SELECT category, round(sum(revenue),2) AS rev FROM sales_orders GROUP BY 1 ORDER BY 2 DESC"}, headers=analyst_h)
    assert r.status_code == 200 and r.json()["columns"] == ["category", "rev"] and r.json()["row_count"] == 4
    meta = client.post("/api/analytics/query", json={"sql": "SELECT count(*) AS n FROM _pipeline_runs WHERE status='success'"}, headers=analyst_h).json()
    assert meta["rows"][0][0] >= 3
    assert client.get("/api/analytics/history", headers=analyst_h).json()[0]["status"] == "success"
    csv = client.post("/api/analytics/export", json={"sql": "SELECT * FROM product_catalog"}, headers=analyst_h)
    assert csv.status_code == 200 and csv.text.startswith("product_id")


@pytest.mark.parametrize("sql", ["DELETE FROM sales_orders", "SELECT * FROM read_parquet('/etc/x')", "INSTALL httpfs", "ATTACH 'x.db'",
                                 "SELECT * FROM 'data/lake/ws2/curated/budget_lines/v1/part-0000.parquet'", "SELECT 1; DROP TABLE x", "PRAGMA version",
                                 "SELECT getenv('JWT_SECRET')", "SET enable_external_access=true"])
def test_unsafe_sql_rejected(client, analyst_h, sql):
    assert client.post("/api/analytics/query", json={"sql": sql}, headers=analyst_h).status_code == 400


def test_query_timeout(client, analyst_h, monkeypatch):
    from app.services import analytics

    monkeypatch.setattr(analytics.settings, "query_timeout_s", 1)
    r = client.post("/api/analytics/query", json={"sql": "SELECT count(*) FROM range(100000000000) a"}, headers=analyst_h)
    assert r.status_code == 400 and "timeout" in r.json()["detail"]


def test_row_limit(client, analyst_h):
    r = client.post("/api/analytics/query", json={"sql": "SELECT * FROM range(10)", "max_rows": 3}, headers=analyst_h).json()
    assert r["row_count"] == 3 and r["truncated"] is True


# ---------------- permissions & isolation ----------------
def test_workspace_isolation(client, analyst_h, finance_h, db):
    fin_ds = db.scalar(select(Dataset).where(Dataset.name == "budget_lines"))
    assert client.get(f"/api/datasets/{fin_ds.id}", headers=analyst_h).status_code == 404
    assert client.post("/api/analytics/query", json={"sql": "SELECT * FROM budget_lines"}, headers=analyst_h).status_code == 400
    r = client.post("/api/analytics/query", json={"sql": "SELECT * FROM budget_lines"}, headers={**finance_h})
    assert r.status_code == 200 and r.json()["row_count"] == 3
    assert client.post("/api/analytics/query", json={"sql": "SELECT * FROM sales_orders"}, headers=finance_h).status_code == 400
    assert client.get("/api/sources", headers={**analyst_h, "X-Workspace-Id": str(fin_ds.workspace_id)}).status_code == 403


def test_dataset_permissions_by_role(client, viewer_h, analyst_h, eng_h):
    ds = next(d for d in client.get("/api/datasets", headers=viewer_h).json() if d["name"] == "sales_orders")
    assert client.get(f"/api/datasets/{ds['id']}/preview", headers=viewer_h).status_code == 200
    assert client.get(f"/api/datasets/{ds['id']}/download", headers=viewer_h).status_code == 403
    assert client.post("/api/analytics/query", json={"sql": "SELECT 1"}, headers=viewer_h).status_code == 403
    assert client.get(f"/api/datasets/{ds['id']}/download?format=parquet", headers=analyst_h).status_code == 200
    assert client.patch(f"/api/datasets/{ds['id']}", json={"retention_days": 30}, headers=analyst_h).status_code == 403
    assert client.patch(f"/api/datasets/{ds['id']}", json={"retention_days": 30}, headers=eng_h).status_code == 200


def test_dashboards_render_for_viewers(client, viewer_h):
    dash = client.get("/api/dashboards", headers=viewer_h).json()
    assert {d["name"] for d in dash} >= {"Sales & revenue", "User engagement", "IoT sensor readings", "Pipeline performance"}
    data = client.get(f"/api/dashboards/{dash[0]['id']}/data", headers=viewer_h).json()
    assert data["results"]["w1"]["rows"][0][0] > 0


def test_lineage_chain(client, viewer_h):
    g = client.get("/api/lineage", headers=viewer_h).json()
    kinds = {n["kind"] for n in g["nodes"]}
    assert kinds >= {"source", "dataset", "pipeline", "transformation", "dashboard"}
    sales = next(n for n in g["nodes"] if n["label"] == "curated.sales_orders")
    focus = client.get(f"/api/lineage?focus={sales['id']}", headers=viewer_h).json()
    assert any(n["kind"] == "source" for n in focus["nodes"]) and any(n["kind"] == "dashboard" for n in focus["nodes"])


def test_quality_summary(client, viewer_h):
    s = client.get("/api/quality/summary", headers=viewer_h).json()
    assert s["overall_score"] is not None and s["pipelines"] and s["trend"]


def test_auth_and_rate_limit(client):
    assert client.get("/api/datasets").status_code == 401
    from fastapi import HTTPException

    from app.infra import rate_limit

    for _ in range(2):
        rate_limit("dp-test", 2)
    with pytest.raises(HTTPException):
        rate_limit("dp-test", 2)


def test_overview_and_health(client, viewer_h):
    o = client.get("/api/overview", headers=viewer_h).json()
    assert o["counts"]["datasets"] > 5 and o["last_24h"]["runs"] >= 3
    h = client.get("/api/system/health", headers=viewer_h).json()
    assert h["postgres"]["status"] == "healthy" and h["data_lake"]["backend"] == "local"

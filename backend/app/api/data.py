import io
from datetime import datetime, timedelta, timezone

import pandas as pd
from fastapi import APIRouter, Depends, HTTPException, Query
from fastapi.responses import StreamingResponse
from pydantic import BaseModel, Field
from sqlalchemy import select
from sqlalchemy.orm import Session

from ..db import get_db
from ..models import Dashboard, Dataset, DatasetVersion, LineageEdge, Pipeline, QualityReport, QueryHistory, SavedQuery, Source, Transformation, utcnow
from ..security import ANALYST, ENGINEER, VIEWER, Ctx, audit
from ..services import analytics, catalog
from ..services.analytics import QueryError
from ..services.generators import Generator

router = APIRouter(tags=["datasets, quality, analytics, lineage"])


def _fresh(ds: Dataset) -> dict:
    if not ds.last_updated:
        return {"age_s": None, "status": "never"}
    age = (utcnow() - ds.last_updated).total_seconds()
    return {"age_s": round(age), "status": "fresh" if age < 3 * 3600 else "stale" if age < 48 * 3600 else "old"}


def ds_out(ds: Dataset) -> dict:
    return {"id": ds.id, "name": ds.name, "zone": ds.zone, "sql_name": f"{ds.zone}_{ds.name}", "description": ds.description, "storage": ds.storage,
            "current_version": ds.current_version, "schema": ds.schema, "row_count": ds.row_count, "size_bytes": ds.size_bytes, "partition_by": ds.partition_by,
            "partitions": ds.partitions, "retention_days": ds.retention_days, "keep_versions": ds.keep_versions, "tags": ds.tags, "is_demo": ds.is_demo,
            "last_updated": ds.last_updated.isoformat() if ds.last_updated else None, "freshness": _fresh(ds)}


def _ds(db, ctx, did) -> Dataset:
    ds = db.get(Dataset, did)
    if not ds or ds.workspace_id != ctx.ws_id:
        raise HTTPException(404, "Dataset not found")  # never reveal datasets of other workspaces
    return ds


# ---------------- datasets ----------------
@router.get("/datasets")
def list_ds(ctx: Ctx = Depends(VIEWER), db: Session = Depends(get_db), zone: str | None = None):
    q = select(Dataset).where(Dataset.workspace_id == ctx.ws_id)
    if zone:
        q = q.where(Dataset.zone == zone)
    return [ds_out(d) for d in db.scalars(q.order_by(Dataset.zone, Dataset.name))]


@router.get("/datasets/{did}")
def get_ds(did: int, ctx: Ctx = Depends(VIEWER), db: Session = Depends(get_db)):
    ds = _ds(db, ctx, did)
    versions = [{"version": v.version, "rows": v.rows, "size_bytes": v.size_bytes, "partitions": len(v.partitions), "produced_by": v.produced_by,
                 "content_hash": (v.content_hash or "")[:12], "created_at": v.created_at.isoformat(), "path": v.path}
                for v in db.scalars(select(DatasetVersion).where(DatasetVersion.dataset_id == ds.id).order_by(DatasetVersion.version.desc()))]
    up = [e.src for e in db.scalars(select(LineageEdge).where(LineageEdge.workspace_id == ctx.ws_id, LineageEdge.dst == f"dataset:{ds.id}"))]
    down = [e.dst for e in db.scalars(select(LineageEdge).where(LineageEdge.workspace_id == ctx.ws_id, LineageEdge.src == f"dataset:{ds.id}"))]
    return {**ds_out(ds), "versions": versions, "upstream": up, "downstream": down}


@router.get("/datasets/{did}/preview")
def preview_ds(did: int, version: int | None = None, limit: int = Query(100, le=1000), ctx: Ctx = Depends(VIEWER), db: Session = Depends(get_db)):
    ds = _ds(db, ctx, did)
    try:
        df = catalog.load(db, ds, version, limit=limit)
    except LookupError as e:
        raise HTTPException(404, str(e))
    df = df.head(limit)
    df = df.astype(object).where(df.notna(), None)
    return {"columns": list(df.columns), "rows": [[(v.isoformat() if hasattr(v, "isoformat") else (v.item() if hasattr(v, "item") else v)) for v in r] for r in df.itertuples(index=False)]}


@router.get("/datasets/{did}/download")
def download_ds(did: int, format: str = Query("csv", pattern="^(csv|parquet)$"), version: int | None = None, ctx: Ctx = Depends(ANALYST), db: Session = Depends(get_db)):
    ds = _ds(db, ctx, did)
    df = catalog.load(db, ds, version)
    buf = io.BytesIO()
    if format == "csv":
        df.to_csv(buf, index=False)
        media = "text/csv"
    else:
        df.to_parquet(buf, index=False)
        media = "application/octet-stream"
    audit(db, ctx, "dataset.download", f"dataset:{ds.id}", {"format": format, "rows": len(df)})
    buf.seek(0)
    return StreamingResponse(buf, media_type=media, headers={"Content-Disposition": f'attachment; filename="{ds.zone}_{ds.name}_v{version or ds.current_version}.{format}"'})


class DsPatch(BaseModel):
    description: str | None = None
    retention_days: int | None = Field(default=None, ge=1, le=3650)
    keep_versions: int | None = Field(default=None, ge=1, le=100)
    tags: list[str] | None = None


@router.patch("/datasets/{did}")
def patch_ds(did: int, body: DsPatch, ctx: Ctx = Depends(ENGINEER), db: Session = Depends(get_db)):
    ds = _ds(db, ctx, did)
    for k, v in body.model_dump(exclude_none=True).items():
        if k == "tags" and ds.storage == "stream":
            v = [t for t in ds.tags if t.startswith("pipeline:")] + v
        setattr(ds, k, v)
    if ds.storage == "lake":
        catalog.enforce_retention(db, ds)
    db.commit()
    audit(db, ctx, "dataset.update", f"dataset:{ds.id}", body.model_dump(exclude_none=True))
    return ds_out(ds)


# ---------------- quality ----------------
@router.get("/quality/reports")
def quality_reports(ctx: Ctx = Depends(VIEWER), db: Session = Depends(get_db), pipeline_id: int | None = None, limit: int = 50):
    q = select(QualityReport).where(QualityReport.workspace_id == ctx.ws_id)
    if pipeline_id:
        q = q.where(QualityReport.pipeline_id == pipeline_id)
    names = {p.id: p.name for p in db.scalars(select(Pipeline).where(Pipeline.workspace_id == ctx.ws_id))}
    return [{"id": r.id, "pipeline_id": r.pipeline_id, "pipeline": names.get(r.pipeline_id), "run_id": r.run_id, "dataset": r.dataset_name, "score": r.score,
             "rows_checked": r.rows_checked, "rows_failed": r.rows_failed, "results": r.results, "created_at": r.created_at.isoformat()}
            for r in db.scalars(q.order_by(QualityReport.id.desc()).limit(limit))]


@router.get("/quality/summary")
def quality_summary(ctx: Ctx = Depends(VIEWER), db: Session = Depends(get_db)):
    reports = list(db.scalars(select(QualityReport).where(QualityReport.workspace_id == ctx.ws_id).order_by(QualityReport.created_at)))
    names = {p.id: p.name for p in db.scalars(select(Pipeline).where(Pipeline.workspace_id == ctx.ws_id))}
    latest: dict[int, QualityReport] = {}
    for r in reports:
        latest[r.pipeline_id] = r
    failing = [{"pipeline": names.get(r.pipeline_id), "rule": x["rule"], "message": x["message"], "samples": x.get("samples", [])[:3]} for r in latest.values() for x in r.results if not x["passed"]]
    return {
        "overall_score": round(sum(r.score for r in latest.values()) / len(latest), 2) if latest else None,
        "pipelines": [{"pipeline_id": pid, "pipeline": names.get(pid), "score": r.score, "rules": len(r.results), "failed_rules": sum(1 for x in r.results if not x["passed"]),
                       "rows_failed": r.rows_failed, "at": r.created_at.isoformat()} for pid, r in latest.items()],
        "trend": [{"t": r.created_at.isoformat(), "pipeline": names.get(r.pipeline_id), "score": r.score} for r in reports[-200:]],
        "failing_rules": failing,
    }


# ---------------- analytics ----------------
class QueryIn(BaseModel):
    sql: str = Field(min_length=1, max_length=20000)
    max_rows: int | None = Field(default=None, ge=1, le=50000)


@router.get("/analytics/tables")
def tables(ctx: Ctx = Depends(VIEWER), db: Session = Depends(get_db)):
    names = analytics.table_names(db, ctx.ws_id)
    out = [{"table": n, "dataset_id": d.id, "zone": d.zone, "rows": d.row_count, "columns": [c["name"] for c in d.schema] if d.schema else []} for n, d in sorted(names.items())]
    out += [{"table": "_pipeline_runs", "dataset_id": None, "zone": "metadata", "rows": None, "columns": ["run_id", "pipeline", "status", "duration_s", "records_read", "records_written", "quality_score"]},
            {"table": "_quality_reports", "dataset_id": None, "zone": "metadata", "rows": None, "columns": ["pipeline", "dataset", "score", "rows_failed", "created_at"]}]
    return out


@router.post("/analytics/query")
def query(body: QueryIn, ctx: Ctx = Depends(ANALYST), db: Session = Depends(get_db)):
    h = QueryHistory(workspace_id=ctx.ws_id, user_id=ctx.user.id, sql=body.sql, status="running")
    try:
        res = analytics.run_query(db, ctx.ws_id, body.sql, body.max_rows)
        h.status, h.rows, h.duration_ms = "success", res["row_count"], res["duration_ms"]
        db.add(h)
        db.commit()
        return res
    except QueryError as e:
        h.status, h.error = "error", str(e)
        db.add(h)
        db.commit()
        raise HTTPException(400, str(e))


@router.post("/analytics/export")
def export(body: QueryIn, ctx: Ctx = Depends(ANALYST), db: Session = Depends(get_db)):
    try:
        res = analytics.run_query(db, ctx.ws_id, body.sql, max_rows=body.max_rows or 50000)
    except QueryError as e:
        raise HTTPException(400, str(e))
    buf = io.StringIO()
    pd.DataFrame(res["rows"], columns=res["columns"]).to_csv(buf, index=False)
    audit(db, ctx, "analytics.export", None, {"rows": res["row_count"]})
    return StreamingResponse(iter([buf.getvalue()]), media_type="text/csv", headers={"Content-Disposition": 'attachment; filename="query_result.csv"'})


@router.get("/analytics/history")
def history(ctx: Ctx = Depends(ANALYST), db: Session = Depends(get_db), limit: int = 50):
    return [{"id": h.id, "sql": h.sql, "status": h.status, "rows": h.rows, "duration_ms": h.duration_ms, "error": h.error, "created_at": h.created_at.isoformat()}
            for h in db.scalars(select(QueryHistory).where(QueryHistory.workspace_id == ctx.ws_id, QueryHistory.user_id == ctx.user.id).order_by(QueryHistory.id.desc()).limit(limit))]


class SavedIn(BaseModel):
    name: str = Field(min_length=1, max_length=128)
    sql: str
    chart: dict = {}


@router.get("/analytics/saved")
def saved(ctx: Ctx = Depends(VIEWER), db: Session = Depends(get_db)):
    return [{"id": s.id, "name": s.name, "sql": s.sql, "chart": s.chart, "created_at": s.created_at.isoformat()} for s in db.scalars(select(SavedQuery).where(SavedQuery.workspace_id == ctx.ws_id).order_by(SavedQuery.id.desc()))]


@router.post("/analytics/saved", status_code=201)
def save(body: SavedIn, ctx: Ctx = Depends(ANALYST), db: Session = Depends(get_db)):
    from ..services.sqlguard import UnsafeQuery, check_select

    try:
        check_select(body.sql)
    except UnsafeQuery as e:
        raise HTTPException(400, str(e))
    s = SavedQuery(workspace_id=ctx.ws_id, name=body.name, sql=body.sql, chart=body.chart, created_by=ctx.user.id)
    db.add(s)
    db.commit()
    return {"id": s.id}


@router.delete("/analytics/saved/{sid}", status_code=204)
def del_saved(sid: int, ctx: Ctx = Depends(ANALYST), db: Session = Depends(get_db)):
    s = db.get(SavedQuery, sid)
    if not s or s.workspace_id != ctx.ws_id:
        raise HTTPException(404, "Not found")
    db.delete(s)
    db.commit()


# ---------------- dashboards ----------------
class DashIn(BaseModel):
    name: str = Field(min_length=1, max_length=128)
    description: str = ""
    widgets: list[dict] = []


WIDGET_TYPES = {"kpi", "bar", "line", "area", "table", "pie"}


def dash_out(d: Dashboard) -> dict:
    return {"id": d.id, "name": d.name, "description": d.description, "widgets": d.widgets, "is_demo": d.is_demo, "updated_at": d.updated_at.isoformat() if d.updated_at else None}


@router.get("/dashboards")
def list_dash(ctx: Ctx = Depends(VIEWER), db: Session = Depends(get_db)):
    return [dash_out(d) for d in db.scalars(select(Dashboard).where(Dashboard.workspace_id == ctx.ws_id).order_by(Dashboard.id))]


def _lineage_for_dashboard(db, ctx, d: Dashboard):
    names = analytics.table_names(db, ctx.ws_id)
    db.query(LineageEdge).filter(LineageEdge.workspace_id == ctx.ws_id, LineageEdge.dst == f"dashboard:{d.id}").delete()
    for w in d.widgets:
        for t in analytics.referenced_tables(w.get("sql", "")):
            if t in names:
                catalog.add_edge(db, ctx.ws_id, f"dataset:{names[t].id}", f"dashboard:{d.id}", "query")
    db.commit()


def _check_widgets(widgets):
    from ..services.sqlguard import UnsafeQuery, check_select

    for w in widgets:
        if w.get("type") not in WIDGET_TYPES:
            raise HTTPException(422, f"widget type must be one of {sorted(WIDGET_TYPES)}")
        try:
            check_select(w.get("sql", ""))
        except UnsafeQuery as e:
            raise HTTPException(422, f"Widget '{w.get('title')}': {e}")


@router.post("/dashboards", status_code=201)
def create_dash(body: DashIn, ctx: Ctx = Depends(ANALYST), db: Session = Depends(get_db)):
    _check_widgets(body.widgets)
    d = Dashboard(workspace_id=ctx.ws_id, name=body.name, description=body.description, widgets=body.widgets, created_by=ctx.user.id)
    db.add(d)
    db.commit()
    _lineage_for_dashboard(db, ctx, d)
    return dash_out(d)


@router.put("/dashboards/{did}")
def update_dash(did: int, body: DashIn, ctx: Ctx = Depends(ANALYST), db: Session = Depends(get_db)):
    d = db.get(Dashboard, did)
    if not d or d.workspace_id != ctx.ws_id:
        raise HTTPException(404, "Dashboard not found")
    _check_widgets(body.widgets)
    d.name, d.description, d.widgets = body.name, body.description, body.widgets
    db.commit()
    _lineage_for_dashboard(db, ctx, d)
    return dash_out(d)


@router.delete("/dashboards/{did}", status_code=204)
def delete_dash(did: int, ctx: Ctx = Depends(ANALYST), db: Session = Depends(get_db)):
    d = db.get(Dashboard, did)
    if not d or d.workspace_id != ctx.ws_id:
        raise HTTPException(404, "Dashboard not found")
    db.delete(d)
    db.query(LineageEdge).filter(LineageEdge.workspace_id == ctx.ws_id, LineageEdge.dst == f"dashboard:{did}").delete()
    db.commit()


@router.get("/dashboards/{did}/data")
def dash_data(did: int, ctx: Ctx = Depends(VIEWER), db: Session = Depends(get_db)):
    """Execute every widget's query (viewers can view dashboards but not run ad-hoc SQL)."""
    d = db.get(Dashboard, did)
    if not d or d.workspace_id != ctx.ws_id:
        raise HTTPException(404, "Dashboard not found")
    out = {}
    for w in d.widgets:
        try:
            out[w["id"]] = analytics.run_query(db, ctx.ws_id, w["sql"], max_rows=1000)
        except QueryError as e:
            out[w["id"]] = {"error": str(e)}
    return {"dashboard": dash_out(d), "results": out, "generated_at": utcnow().isoformat()}


# ---------------- lineage ----------------
@router.get("/lineage")
def lineage(ctx: Ctx = Depends(VIEWER), db: Session = Depends(get_db), focus: str | None = None):
    edges = list(db.scalars(select(LineageEdge).where(LineageEdge.workspace_id == ctx.ws_id)))
    ids: dict[str, set[int]] = {}
    for e in edges:
        for ref in (e.src, e.dst):
            k, _, i = ref.partition(":")
            ids.setdefault(k, set()).add(int(i))
    nodes = []
    from ..models import PipelineRun

    for s in db.scalars(select(Source).where(Source.id.in_(ids.get("source", [])))):
        nodes.append({"id": f"source:{s.id}", "kind": "source", "label": s.name, "sub": s.source_type, "status": s.status, "link": f"/sources/{s.id}"})
    for d in db.scalars(select(Dataset).where(Dataset.id.in_(ids.get("dataset", [])))):
        nodes.append({"id": f"dataset:{d.id}", "kind": "dataset", "label": f"{d.zone}.{d.name}", "sub": f"v{d.current_version} · {d.row_count} rows" if d.storage == "lake" else "live stream", "status": _fresh(d)["status"], "link": f"/datasets/{d.id}"})
    for p in db.scalars(select(Pipeline).where(Pipeline.id.in_(ids.get("pipeline", [])))):
        last = db.scalar(select(PipelineRun).where(PipelineRun.pipeline_id == p.id).order_by(PipelineRun.id.desc()))
        st = last.status if last else ("running" if p.mode == "streaming" and p.active else "never")
        nodes.append({"id": f"pipeline:{p.id}", "kind": "pipeline", "label": p.name, "sub": p.mode, "status": st, "link": f"/pipelines/{p.id}"})
    for t in db.scalars(select(Transformation).where(Transformation.id.in_(ids.get("transformation", [])))):
        nodes.append({"id": f"transformation:{t.id}", "kind": "transformation", "label": t.name, "sub": f"v{t.version} · {len(t.steps)} steps", "status": "ok", "link": "/transformations"})
    for d in db.scalars(select(Dashboard).where(Dashboard.id.in_(ids.get("dashboard", [])))):
        nodes.append({"id": f"dashboard:{d.id}", "kind": "dashboard", "label": d.name, "sub": f"{len(d.widgets)} widgets", "status": "ok", "link": f"/dashboards/{d.id}"})
    e_out = [{"source": e.src, "target": e.dst, "label": e.label} for e in edges]
    if focus:
        keep = {focus}
        changed = True
        while changed:  # walk both directions from the focused node
            changed = False
            for e in e_out:
                if e["source"] in keep and e["target"] not in keep or e["target"] in keep and e["source"] not in keep:
                    keep |= {e["source"], e["target"]}
                    changed = True
        nodes = [n for n in nodes if n["id"] in keep]
        e_out = [e for e in e_out if e["source"] in keep and e["target"] in keep]
    return {"nodes": nodes, "edges": e_out}


# ---------------- demo REST feed (synthetic) ----------------

@router.get("/demo/feeds/orders", include_in_schema=True)
def demo_orders(page: int = Query(1, ge=1, le=50), page_size: int = Query(500, ge=1, le=2000)):
    """Synthetic orders served as a paginated REST API for the 'Orders REST feed' demo source.
    Data changes each hour (seeded by the hour) so hourly ingestion picks up new orders, while
    re-ingesting within the same hour is idempotent."""
    hour = datetime.now(timezone.utc).replace(minute=0, second=0, microsecond=0, tzinfo=None)
    g = Generator("sales", seed=int(hour.timestamp()) * 100 + page, duplicate_rate=0.02, late_rate=0, malformed_rate=0.01)
    rows = g.batch(page_size, hour - timedelta(hours=24), hour)
    return {"page": page, "page_size": page_size, "synthetic": True, "data": rows}

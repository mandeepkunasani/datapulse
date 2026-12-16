from datetime import timedelta

from fastapi import APIRouter, Depends, HTTPException
from sqlalchemy import func, select, text
from sqlalchemy.orm import Session

from .. import lake
from ..config import get_settings
from ..db import get_db
from ..infra import get_redis
from ..models import (AuditLog, Dataset, Membership, IngestionRun, Notification, Pipeline, PipelineRun, QualityReport, Source, StreamAggregate, StreamStatus, User,
                      utcnow)
from ..security import OWNER, VIEWER, Ctx, require_service
from ..services import airflow
from ..services.pipelines import STAGES, create_run, finish, run_stage, StageError
from ..services.streaming import KINDS, producer
from .pipelines import p_out, run_out, stream_out

router = APIRouter(tags=["monitoring & admin"])
settings = get_settings()


@router.get("/overview")
def overview(ctx: Ctx = Depends(VIEWER), db: Session = Depends(get_db)):
    ws = ctx.ws_id
    since = utcnow() - timedelta(hours=24)
    runs = list(db.scalars(select(PipelineRun).where(PipelineRun.workspace_id == ws, PipelineRun.created_at >= since)))
    ing = list(db.scalars(select(IngestionRun).where(IngestionRun.workspace_id == ws, IngestionRun.started_at >= since)))
    datasets = list(db.scalars(select(Dataset).where(Dataset.workspace_id == ws)))
    pipes = list(db.scalars(select(Pipeline).where(Pipeline.workspace_id == ws)))
    streams = [db.get(StreamStatus, p.id) for p in pipes if p.mode == "streaming"]
    streams = [s for s in streams if s]
    qr = db.scalars(select(QualityReport).where(QualityReport.workspace_id == ws).order_by(QualityReport.id.desc()).limit(20)).all()
    # throughput: stream aggregate events per minute for last 30 minutes
    agg = db.scalars(select(StreamAggregate).where(StreamAggregate.workspace_id == ws, StreamAggregate.window_start >= utcnow() - timedelta(minutes=30))).all()
    names = {p.id: p.stream_config.get("kind", p.name) for p in pipes}
    tp: dict[str, dict] = {}
    for a in agg:
        k = a.window_start.replace(second=0).strftime("%H:%M")
        row = tp.setdefault(k, {"minute": k})
        n = a.metrics.get("events") or a.metrics.get("readings") or 0
        row[names.get(a.pipeline_id, "other")] = row.get(names.get(a.pipeline_id, "other"), 0) + n
    stale = [d for d in datasets if d.storage == "lake" and d.zone == "curated" and d.last_updated and (utcnow() - d.last_updated).total_seconds() > 6 * 3600]
    return {
        "counts": {"sources": db.scalar(select(func.count(Source.id)).where(Source.workspace_id == ws)), "datasets": len(datasets),
                   "pipelines": len(pipes), "streaming_pipelines": sum(1 for p in pipes if p.mode == "streaming"),
                   "lake_bytes": sum(d.size_bytes for d in datasets), "rows_in_lake": sum(d.row_count for d in datasets if d.storage == "lake")},
        "last_24h": {"runs": len(runs), "succeeded": sum(r.status == "success" for r in runs), "failed": sum(r.status == "failed" for r in runs),
                     "records_written": sum(r.records_written for r in runs), "records_quarantined": sum(r.records_quarantined for r in runs),
                     "ingestions": len(ing), "ingested_records": sum(i.records_written for i in ing)},
        "streaming": {"events_per_sec": round(sum(s.events_per_sec for s in streams if s.status == "running"), 2), "running": sum(s.status == "running" for s in streams),
                      "late_events": sum(s.late_events for s in streams), "duplicates": sum(s.duplicates for s in streams), "dead_letters": sum(s.dead_letters for s in streams)},
        "throughput": sorted(tp.values(), key=lambda r: r["minute"]),
        "quality_score": round(sum(q.score for q in qr) / len(qr), 2) if qr else None,
        "stale_datasets": [{"id": d.id, "name": f"{d.zone}.{d.name}", "last_updated": d.last_updated.isoformat()} for d in stale],
        "recent_runs": [{**run_out(r, brief=True), "pipeline": next((p.name for p in pipes if p.id == r.pipeline_id), None)} for r in sorted(runs, key=lambda r: -r.id)[:8]],
        "notifications": [{"id": n.id, "level": n.level, "title": n.title, "body": n.body, "link": n.link, "read": n.read, "created_at": n.created_at.isoformat()}
                          for n in db.scalars(select(Notification).where(Notification.workspace_id == ws).order_by(Notification.id.desc()).limit(10))],
        "data_label": "All demo sources are synthetic; numbers come from data processed by this platform's pipelines.",
    }


@router.get("/ingestion/monitor")
def ingestion_monitor(ctx: Ctx = Depends(VIEWER), db: Session = Depends(get_db)):
    from .sources import run_out as irun

    srcs = {s.id: s for s in db.scalars(select(Source).where(Source.workspace_id == ctx.ws_id))}
    runs = list(db.scalars(select(IngestionRun).where(IngestionRun.workspace_id == ctx.ws_id).order_by(IngestionRun.id.desc()).limit(100)))
    pipes = list(db.scalars(select(Pipeline).where(Pipeline.workspace_id == ctx.ws_id, Pipeline.mode == "streaming")))
    return {"runs": [{**irun(r), "source": srcs[r.source_id].name if r.source_id in srcs else None, "source_type": srcs[r.source_id].source_type if r.source_id in srcs else None} for r in runs],
            "streams": [{"pipeline_id": p.id, "name": p.name, "kind": p.stream_config.get("kind"), "topic": p.stream_config.get("topic"), "active": p.active,
                         "status": stream_out(st) if (st := db.get(StreamStatus, p.id)) else None} for p in pipes],
            "generators": producer.status(), "engine": settings.stream_engine, "kafka_enabled": settings.kafka_enabled}


@router.get("/stream/{pid}/series")
def stream_series(pid: int, minutes: int = 30, ctx: Ctx = Depends(VIEWER), db: Session = Depends(get_db)):
    p = db.get(Pipeline, pid)
    if not p or p.workspace_id != ctx.ws_id:
        raise HTTPException(404, "Not found")
    rows = db.scalars(select(StreamAggregate).where(StreamAggregate.pipeline_id == pid, StreamAggregate.window_start >= utcnow() - timedelta(minutes=minutes)).order_by(StreamAggregate.window_start)).all()
    return [{"window_start": r.window_start.isoformat(), "group": r.group_key, **r.metrics} for r in rows]


@router.get("/system/health")
def health(ctx: Ctx = Depends(VIEWER), db: Session = Depends(get_db)):
    out = {}
    try:
        db.execute(text("SELECT 1"))
        out["postgres"] = {"status": "healthy", "engine": db.bind.dialect.name}
    except Exception as e:
        out["postgres"] = {"status": "down", "error": str(e)[:200]}
    try:
        out["data_lake"] = lake.store().health()
    except Exception as e:
        out["data_lake"] = {"status": "down", "error": type(e).__name__}
    out["redis"] = {"status": "healthy" if get_redis() is not None else ("not_configured" if not settings.redis_url else "down")}
    if settings.kafka_enabled:
        try:
            from confluent_kafka.admin import AdminClient

            md = AdminClient({"bootstrap.servers": settings.kafka_bootstrap}).list_topics(timeout=3)
            out["kafka"] = {"status": "healthy", "brokers": len(md.brokers), "topics": sorted(t for t in md.topics if not t.startswith("__"))}
        except Exception as e:
            out["kafka"] = {"status": "down", "error": type(e).__name__}
    else:
        out["kafka"] = {"status": "not_configured", "detail": "In-memory event feed in use"}
    out["airflow"] = airflow.health()
    sts = list(db.scalars(select(StreamStatus)))
    spark = [s for s in sts if s.engine == "spark"]
    out["stream_engine"] = {"status": "healthy" if any(s.status == "running" and s.last_batch_at and (utcnow() - s.last_batch_at).total_seconds() < 60 for s in sts) else "idle",
                            "engine": settings.stream_engine, "spark_jobs": [{"pipeline_id": s.pipeline_id, "status": s.status, "last_batch_at": s.last_batch_at.isoformat() if s.last_batch_at else None} for s in spark]}
    return out


@router.get("/notifications")
def notifications(ctx: Ctx = Depends(VIEWER), db: Session = Depends(get_db)):
    return [{"id": n.id, "level": n.level, "title": n.title, "body": n.body, "link": n.link, "read": n.read, "created_at": n.created_at.isoformat()}
            for n in db.scalars(select(Notification).where(Notification.workspace_id == ctx.ws_id).order_by(Notification.id.desc()).limit(50))]


@router.post("/notifications/read")
def mark_read(ctx: Ctx = Depends(VIEWER), db: Session = Depends(get_db)):
    db.query(Notification).filter(Notification.workspace_id == ctx.ws_id).update({"read": True})
    db.commit()
    return {"ok": True}


@router.get("/audit-logs")
def audit_logs(ctx: Ctx = Depends(OWNER), db: Session = Depends(get_db), limit: int = 200):
    names = {u.id: u.email for u in db.scalars(select(User))}
    return [{"id": a.id, "user": names.get(a.user_id), "action": a.action, "entity": a.entity, "details": a.details, "created_at": a.created_at.isoformat()}
            for a in db.scalars(select(AuditLog).where((AuditLog.workspace_id == ctx.ws_id) | (AuditLog.workspace_id.is_(None) & AuditLog.user_id.in_(
                select(Membership.user_id).where(Membership.workspace_id == ctx.ws_id)))).order_by(AuditLog.id.desc()).limit(limit))]


# ---------------- internal endpoints for Airflow (service token) ----------------
internal = APIRouter(prefix="/internal", tags=["internal (Airflow)"], dependencies=[Depends(require_service)])


@internal.get("/pipelines")
def internal_pipelines(db: Session = Depends(get_db)):
    """Pipeline definitions the Airflow DAG factory turns into DAGs."""
    from ..services.pipelines import TEMPLATES

    return [{"id": p.id, "dag_id": airflow.dag_id(p), "name": p.name, "description": p.description, "schedule": p.schedule, "retries": p.retries, "retry_delay_s": p.retry_delay_s,
             "stages": TEMPLATES.get(p.template, TEMPLATES["batch_etl"])["stages"], "active": p.active, "workspace_id": p.workspace_id}
            for p in db.scalars(select(Pipeline).where(Pipeline.mode == "batch"))]


@internal.post("/pipelines/{pid}/runs")
def internal_create_run(pid: int, db: Session = Depends(get_db)):
    p = db.get(Pipeline, pid)
    if not p:
        raise HTTPException(404, "Pipeline not found")
    r = create_run(db, p, "schedule", "airflow")
    return {"run_id": r.id}


@internal.post("/runs/{rid}/stages/{stage}")
def internal_stage(rid: int, stage: str, db: Session = Depends(get_db)):
    if stage not in STAGES:
        raise HTTPException(404, "Unknown stage")
    if not db.get(PipelineRun, rid):
        raise HTTPException(404, "Run not found")
    try:
        return run_stage(db, rid, stage)
    except StageError as e:
        raise HTTPException(500, str(e))  # Airflow marks the task failed and applies its retry policy


@internal.post("/runs/{rid}/fail")
def internal_fail(rid: int, body: dict | None = None, db: Session = Depends(get_db)):
    r = db.get(PipelineRun, rid)
    if r and r.status not in ("success", "failed"):
        finish(db, r, "failed", (body or {}).get("error", "Airflow task failed after retries"))
    return {"ok": True}


@internal.post("/maintenance/retention")
def internal_retention(db: Session = Depends(get_db)):
    from ..services import catalog

    n = 0
    for ds in db.scalars(select(Dataset).where(Dataset.storage == "lake")):
        catalog.enforce_retention(db, ds)
        n += 1
    cutoff = utcnow() - timedelta(days=7)
    deleted = db.query(StreamAggregate).filter(StreamAggregate.window_start < cutoff).delete()
    db.commit()
    return {"datasets_checked": n, "stream_rows_deleted": deleted}


@internal.get("/freshness")
def internal_freshness(db: Session = Depends(get_db)):
    from ..metrics import DATA_FRESHNESS

    out = []
    for ds in db.scalars(select(Dataset).where(Dataset.storage == "lake", Dataset.last_updated.is_not(None))):
        age = (utcnow() - ds.last_updated).total_seconds()
        DATA_FRESHNESS.labels(dataset=f"ws{ds.workspace_id}.{ds.zone}.{ds.name}").set(age)
        out.append({"dataset": f"{ds.zone}.{ds.name}", "workspace_id": ds.workspace_id, "age_s": round(age)})
    return out

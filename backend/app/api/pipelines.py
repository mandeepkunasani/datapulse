from fastapi import APIRouter, Depends, HTTPException, Query
from pydantic import BaseModel, Field
from sqlalchemy import func, select
from sqlalchemy.orm import Session

from ..config import get_settings
from ..db import get_db
from ..models import Pipeline, PipelineRun, QualityReport, Source, StreamStatus, Transformation
from ..security import ENGINEER, VIEWER, Ctx, audit
from ..services import airflow, catalog
from ..services.pipelines import STAGES, TEMPLATES, trigger
from ..services.quality import RULE_TYPES
from ..services.schema import safe_ident
from ..services.streaming import KINDS, producer, streams
from ..services.transforms import STEP_TYPES, TransformError, run_steps

router = APIRouter(tags=["pipelines & transformations"])
settings = get_settings()


# ---------------- transformations ----------------
class TransformIn(BaseModel):
    name: str = Field(min_length=2, max_length=128)
    description: str = ""
    steps: list[dict]


class PreviewIn(BaseModel):
    dataset: str | None = None  # "raw.web_clickstream" etc.
    source_id: int | None = None
    steps: list[dict]
    limit: int = Field(2000, ge=10, le=20000)


def tr_out(t: Transformation) -> dict:
    return {"id": t.id, "name": t.name, "description": t.description, "steps": t.steps, "version": t.version, "history_versions": [h["version"] for h in t.history],
            "updated_at": t.updated_at.isoformat() if t.updated_at else None}


@router.get("/transformations")
def list_tr(ctx: Ctx = Depends(VIEWER), db: Session = Depends(get_db)):
    return {"step_types": STEP_TYPES, "items": [tr_out(t) for t in db.scalars(select(Transformation).where(Transformation.workspace_id == ctx.ws_id))]}


@router.post("/transformations", status_code=201)
def create_tr(body: TransformIn, ctx: Ctx = Depends(ENGINEER), db: Session = Depends(get_db)):
    _check_steps(body.steps)
    t = Transformation(workspace_id=ctx.ws_id, name=body.name, description=body.description, steps=body.steps, created_by=ctx.user.id)
    db.add(t)
    db.commit()
    audit(db, ctx, "transformation.create", f"transformation:{t.id}")
    return tr_out(t)


@router.put("/transformations/{tid}")
def update_tr(tid: int, body: TransformIn, ctx: Ctx = Depends(ENGINEER), db: Session = Depends(get_db)):
    t = db.get(Transformation, tid)
    if not t or t.workspace_id != ctx.ws_id:
        raise HTTPException(404, "Transformation not found")
    _check_steps(body.steps)
    t.history = [*t.history, {"version": t.version, "steps": t.steps}][-20:]
    t.version += 1
    t.name, t.description, t.steps = body.name, body.description, body.steps
    db.commit()
    audit(db, ctx, "transformation.update", f"transformation:{t.id}", {"version": t.version})
    return tr_out(t)


def _check_steps(steps):
    for i, s in enumerate(steps):
        if s.get("type") not in STEP_TYPES:
            raise HTTPException(422, f"Step {i + 1}: type must be one of {STEP_TYPES}")


@router.post("/transformations/preview")
def preview_tr(body: PreviewIn, ctx: Ctx = Depends(VIEWER), db: Session = Depends(get_db)):
    _check_steps(body.steps)
    try:
        if body.dataset:
            df = catalog.load(db, catalog.resolve(db, ctx.ws_id, body.dataset), limit=body.limit)
        elif body.source_id:
            src = db.get(Source, body.source_id)
            if not src or src.workspace_id != ctx.ws_id:
                raise HTTPException(404, "Source not found")
            from ..services.ingestion import raw_dataset_name
            df = catalog.load(db, catalog.resolve(db, ctx.ws_id, f"raw.{raw_dataset_name(src)}"), limit=body.limit)
        else:
            raise HTTPException(422, "Provide dataset or source_id")
    except LookupError as e:
        raise HTTPException(404, str(e))
    try:
        res, trace = run_steps(df, body.steps, catalog.loader(db, ctx.ws_id), trace=True)
    except TransformError as e:
        raise HTTPException(422, str(e))
    head = res.head(50).astype(object).where(res.head(50).notna(), None)
    return {"input_rows": len(df), "output_rows": len(res), "columns": list(res.columns), "dtypes": {c: str(t) for c, t in res.dtypes.items()}, "trace": trace,
            "rows": [{k: (v.isoformat() if hasattr(v, "isoformat") else (v.item() if hasattr(v, "item") else v)) for k, v in r.items()} for r in head.to_dict("records")]}


# ---------------- pipelines ----------------
class PipelineIn(BaseModel):
    name: str = Field(min_length=2, max_length=128)
    description: str = ""
    mode: str = Field(pattern="^(batch|streaming)$")
    template: str = "batch_etl"
    source_id: int | None = None
    transformation_id: int | None = None
    quality_rules: list[dict] = []
    failure_action: str = Field("quarantine", pattern="^(stop|quarantine)$")
    target_dataset: str
    target_zone: str = Field("curated", pattern="^(cleaned|curated|stream)$")
    partition_by: str | None = None
    schedule: str | None = None
    retries: int = Field(2, ge=0, le=10)
    retry_delay_s: int = Field(30, ge=0, le=3600)
    stream_config: dict = {}
    active: bool = True


def p_out(db: Session, p: Pipeline) -> dict:
    last = db.scalar(select(PipelineRun).where(PipelineRun.pipeline_id == p.id).order_by(PipelineRun.id.desc()))
    st = db.get(StreamStatus, p.id) if p.mode == "streaming" else None
    return {"id": p.id, "name": p.name, "description": p.description, "mode": p.mode, "template": p.template, "source_id": p.source_id,
            "transformation_id": p.transformation_id, "quality_rules": p.quality_rules, "failure_action": p.failure_action, "target": f"{p.target_zone}.{p.target_dataset}",
            "target_dataset": p.target_dataset, "target_zone": p.target_zone, "partition_by": p.partition_by, "schedule": p.schedule, "retries": p.retries,
            "retry_delay_s": p.retry_delay_s, "stream_config": p.stream_config, "active": p.active, "is_demo": p.is_demo, "airflow_dag_id": airflow.dag_id(p) if p.mode == "batch" else None,
            "last_run": run_out(last, brief=True) if last else None, "stream_status": stream_out(st) if st else None}


def stream_out(st: StreamStatus) -> dict:
    return {"engine": st.engine, "status": st.status, "events_total": st.events_total, "events_per_sec": st.events_per_sec, "late_events": st.late_events,
            "duplicates": st.duplicates, "dead_letters": st.dead_letters, "consumer_lag": st.consumer_lag, "watermark": st.watermark.isoformat() if st.watermark else None,
            "last_batch_at": st.last_batch_at.isoformat() if st.last_batch_at else None, "checkpoint_saved_at": (st.checkpoint or {}).get("saved_at"), "error": st.error}


def run_out(r: PipelineRun, brief=False) -> dict:
    d = {"id": r.id, "pipeline_id": r.pipeline_id, "status": r.status, "trigger": r.trigger, "attempt": r.attempt, "orchestrator": r.orchestrator,
         "records_read": r.records_read, "records_written": r.records_written, "records_quarantined": r.records_quarantined, "quality_score": r.quality_score,
         "error": r.error, "created_at": r.created_at.isoformat(), "started_at": r.started_at.isoformat() if r.started_at else None,
         "finished_at": r.finished_at.isoformat() if r.finished_at else None, "duration_ms": r.duration_ms}
    if not brief:
        d.update({"stage_logs": r.stage_logs, "airflow_run_id": r.airflow_run_id, "dataset_version_id": r.dataset_version_id})
    return d


def _p(db, ctx, pid) -> Pipeline:
    p = db.get(Pipeline, pid)
    if not p or p.workspace_id != ctx.ws_id:
        raise HTTPException(404, "Pipeline not found")
    return p


def _check_pipeline(db, ctx, body: PipelineIn):
    if body.template not in TEMPLATES:
        raise HTTPException(422, f"template must be one of {list(TEMPLATES)}")
    for r in body.quality_rules:
        if r.get("type") not in RULE_TYPES:
            raise HTTPException(422, f"quality rule type must be one of {RULE_TYPES}")
    if body.mode == "batch":
        if not body.source_id:
            raise HTTPException(422, "Batch pipelines need a source")
        s = db.get(Source, body.source_id)
        if not s or s.workspace_id != ctx.ws_id:
            raise HTTPException(422, "Source not in this workspace")
        if body.transformation_id:
            t = db.get(Transformation, body.transformation_id)
            if not t or t.workspace_id != ctx.ws_id:
                raise HTTPException(422, "Transformation not in this workspace")
        if body.schedule and not body.schedule.startswith("@"):
            from croniter import croniter
            if not croniter.is_valid(body.schedule):
                raise HTTPException(422, "Invalid cron schedule")
    else:
        if body.stream_config.get("kind") not in KINDS:
            raise HTTPException(422, f"stream_config.kind must be one of {list(KINDS)}")
        body.target_zone = "stream"


@router.get("/pipelines/templates")
def templates(ctx: Ctx = Depends(VIEWER)):
    return {"templates": TEMPLATES, "stages": STAGES, "rule_types": RULE_TYPES, "stream_kinds": {k: {"topic": v["topic"], "group_by": v["group_by"]} for k, v in KINDS.items()}}


@router.get("/pipelines")
def list_p(ctx: Ctx = Depends(VIEWER), db: Session = Depends(get_db)):
    return [p_out(db, p) for p in db.scalars(select(Pipeline).where(Pipeline.workspace_id == ctx.ws_id).order_by(Pipeline.mode, Pipeline.id))]


@router.post("/pipelines", status_code=201)
def create_p(body: PipelineIn, ctx: Ctx = Depends(ENGINEER), db: Session = Depends(get_db)):
    _check_pipeline(db, ctx, body)
    if db.scalar(select(Pipeline).where(Pipeline.workspace_id == ctx.ws_id, Pipeline.name == body.name)):
        raise HTTPException(409, "Pipeline name exists")
    data = body.model_dump()
    data["target_dataset"] = safe_ident(data["target_dataset"])
    p = Pipeline(workspace_id=ctx.ws_id, created_by=ctx.user.id, **data)
    db.add(p)
    db.commit()
    if p.mode == "streaming":
        ds = catalog.get_or_create(db, ctx.ws_id, "stream", p.target_dataset, storage="stream", tags=[f"pipeline:{p.id}"], description=p.description)
        catalog.add_edge(db, ctx.ws_id, f"pipeline:{p.id}", f"dataset:{ds.id}", "stream")
        db.commit()
    audit(db, ctx, "pipeline.create", f"pipeline:{p.id}", {"mode": p.mode})
    return p_out(db, p)


@router.get("/pipelines/{pid}")
def get_p(pid: int, ctx: Ctx = Depends(VIEWER), db: Session = Depends(get_db)):
    return p_out(db, _p(db, ctx, pid))


@router.put("/pipelines/{pid}")
def update_p(pid: int, body: PipelineIn, ctx: Ctx = Depends(ENGINEER), db: Session = Depends(get_db)):
    p = _p(db, ctx, pid)
    _check_pipeline(db, ctx, body)
    for k, v in body.model_dump().items():
        setattr(p, k, safe_ident(v) if k == "target_dataset" else v)
    db.commit()
    audit(db, ctx, "pipeline.update", f"pipeline:{p.id}")
    return p_out(db, p)


@router.delete("/pipelines/{pid}", status_code=204)
def delete_p(pid: int, ctx: Ctx = Depends(ENGINEER), db: Session = Depends(get_db)):
    p = _p(db, ctx, pid)
    streams.stop(p.id)
    db.delete(p)
    db.commit()
    audit(db, ctx, "pipeline.delete", f"pipeline:{pid}")


@router.post("/pipelines/{pid}/run", status_code=202)
def run_p(pid: int, ctx: Ctx = Depends(ENGINEER), db: Session = Depends(get_db)):
    p = _p(db, ctx, pid)
    if p.mode != "batch":
        raise HTTPException(422, "Use /stream/start for streaming pipelines")
    if db.scalar(select(PipelineRun).where(PipelineRun.pipeline_id == p.id, PipelineRun.status.in_(["queued", "running"]))):
        raise HTTPException(409, "A run is already in progress")
    r = trigger(db, p, "manual")
    audit(db, ctx, "pipeline.run", f"pipeline:{p.id}", {"run_id": r.id, "orchestrator": r.orchestrator})
    return run_out(r)


@router.post("/pipelines/{pid}/stream/{action}")
def stream_ctl(pid: int, action: str, ctx: Ctx = Depends(ENGINEER), db: Session = Depends(get_db)):
    p = _p(db, ctx, pid)
    if p.mode != "streaming":
        raise HTTPException(422, "Not a streaming pipeline")
    kind = p.stream_config.get("kind")
    if action == "start":
        p.active = True
        db.commit()
        engine_started = streams.start(p.id)
        return {"started": True, "engine": settings.stream_engine, "note": None if engine_started else "Spark engine processes this stream; start events with the generator."}
    if action == "stop":
        p.active = False
        db.commit()
        streams.stop(p.id)
        st = db.get(StreamStatus, p.id)
        if st:
            st.status = "stopped"
            db.commit()
        return {"stopped": True}
    raise HTTPException(404, "action must be start or stop")


@router.get("/runs")
def list_runs(ctx: Ctx = Depends(VIEWER), db: Session = Depends(get_db), pipeline_id: int | None = None, status: str | None = None, limit: int = Query(100, le=500)):
    q = select(PipelineRun).where(PipelineRun.workspace_id == ctx.ws_id)
    if pipeline_id:
        q = q.where(PipelineRun.pipeline_id == pipeline_id)
    if status:
        q = q.where(PipelineRun.status == status)
    names = {p.id: p.name for p in db.scalars(select(Pipeline).where(Pipeline.workspace_id == ctx.ws_id))}
    return [{**run_out(r, brief=True), "pipeline": names.get(r.pipeline_id)} for r in db.scalars(q.order_by(PipelineRun.id.desc()).limit(limit))]


@router.get("/runs/{rid}")
def get_run(rid: int, ctx: Ctx = Depends(VIEWER), db: Session = Depends(get_db)):
    r = db.get(PipelineRun, rid)
    if not r or r.workspace_id != ctx.ws_id:
        raise HTTPException(404, "Run not found")
    p = db.get(Pipeline, r.pipeline_id)
    qr = db.scalar(select(QualityReport).where(QualityReport.run_id == r.id))
    return {**run_out(r), "pipeline": p.name, "quality": {"score": qr.score, "results": qr.results} if qr else None}


@router.get("/pipelines/{pid}/airflow")
def airflow_status(pid: int, ctx: Ctx = Depends(VIEWER), db: Session = Depends(get_db)):
    p = _p(db, ctx, pid)
    if not settings.airflow_url:
        return {"configured": False, "detail": "AIRFLOW_URL not set; local scheduler handles schedules"}
    try:
        return {"configured": True, **airflow.dag_status(p)}
    except Exception as e:
        return {"configured": True, "error": f"Airflow unreachable: {type(e).__name__}"}


# ---------------- generators (synthetic event producers) ----------------
class GenIn(BaseModel):
    rate_per_sec: float = Field(5, ge=0.2, le=500)


@router.get("/generators")
def gens(ctx: Ctx = Depends(VIEWER)):
    return producer.status()


@router.post("/generators/{kind}/{action}")
def gen_ctl(kind: str, action: str, body: GenIn | None = None, ctx: Ctx = Depends(ENGINEER)):
    if kind not in KINDS:
        raise HTTPException(404, "Unknown generator")
    if action == "start":
        producer.start(kind, (body or GenIn()).rate_per_sec)
    elif action == "stop":
        producer.stop(kind)
    else:
        raise HTTPException(404, "action must be start or stop")
    return producer.status()[kind]

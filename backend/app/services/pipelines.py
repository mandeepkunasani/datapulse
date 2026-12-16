"""Batch pipeline engine.

Six stages — extract, validate, transform, load, quality_report, refresh — each runnable on its own so
Airflow can orchestrate them as separate tasks (with retries per task). Stages hand data to each other
through Parquet in the lake's `_staging/run{id}/` area, so a retried task resumes from the last good stage.
Without Airflow, `execute_run` runs all stages in-process with whole-run retries.
"""
import json
import logging
import os
import threading
import time
import traceback

import httpx
import pandas as pd
from sqlalchemy import select
from sqlalchemy.orm import Session

from .. import lake
from ..config import get_settings
from ..db import SessionLocal
from ..metrics import PIPELINE_DURATION, PIPELINE_RUNS, QUALITY_SCORE, RECORDS_PROCESSED
from ..models import Notification, Pipeline, PipelineRun, QualityReport, Source, Transformation, utcnow
from . import catalog
from .ingestion import ingest, raw_dataset_name
from .quality import ROW_LEVEL, run_checks
from .schema import coerce_to_schema
from .transforms import run_steps

log = logging.getLogger("datapulse.pipelines")
settings = get_settings()
STAGES = ["extract", "validate", "transform", "load", "quality_report", "refresh"]
TEMPLATES = {
    "batch_etl": {"label": "Standard batch ETL", "stages": STAGES, "description": "Extract from a source, validate, transform, load to the lake, report quality, refresh analytics."},
    "incremental_load": {"label": "Incremental load", "stages": STAGES, "description": "Like batch ETL but the source is re-ingested idempotently; unchanged data produces no new version."},
    "quality_audit": {"label": "Quality audit", "stages": ["extract", "validate", "quality_report", "refresh"], "description": "Run quality rules on the latest raw data without transforming or loading it."},
}


class StageError(Exception):
    pass


def _staging(run: PipelineRun, name: str) -> str:
    return f"ws{run.workspace_id}/_staging/run{run.id}/{name}"


def _put_json(run: PipelineRun, name: str, obj):
    lake.store().put(_staging(run, name) + ".json", json.dumps(obj, default=str).encode())


def _get_json(run: PipelineRun, name: str):
    try:
        return json.loads(lake.store().get(_staging(run, name) + ".json"))
    except Exception:
        return None


def _log(db: Session, run: PipelineRun, stage: str, status: str, message: str = "", ms: float | None = None, records: int | None = None):
    logs = [l for l in (run.stage_logs or []) if l["stage"] != stage]
    logs.append({"stage": stage, "status": status, "message": message[:2000], "ms": ms, "records": records, "at": utcnow().isoformat()})
    logs.sort(key=lambda l: STAGES.index(l["stage"]))
    run.stage_logs = logs
    db.commit()


# ---------------- stages ----------------

def st_extract(db: Session, p: Pipeline, run: PipelineRun) -> str:
    src = db.get(Source, p.source_id) if p.source_id else None
    if not src:
        raise StageError("Pipeline has no source")
    ir = ingest(db, src)
    if ir.status == "failed":
        raise StageError(f"Ingestion failed: {ir.error}")
    ds = catalog.resolve(db, p.workspace_id, f"raw.{raw_dataset_name(src)}")
    df = catalog.load(db, ds)
    if df.empty:
        raise StageError("Source returned no rows")
    lake.write_parquet(df, _staging(run, "extract"))
    run.records_read = len(df)
    RECORDS_PROCESSED.labels(pipeline=p.name).inc(len(df))
    return f"read {len(df)} rows from raw.{ds.name} v{ds.current_version} (ingestion {ir.status}: {ir.records_written} new, {ir.duplicates} duplicates, {ir.quarantined} quarantined)"


def _quarantine(db: Session, p: Pipeline, run: PipelineRun, bad: pd.DataFrame, why: str):
    if bad.empty:
        return
    bad = bad.copy()
    bad["_error"] = why
    bad["_run_id"] = run.id
    q = catalog.get_or_create(db, p.workspace_id, "quarantine", f"{p.target_dataset}_quarantine", description=f"Rows rejected by pipeline '{p.name}'")
    catalog.write_version(db, q, bad.astype(str), f"pipeline_run:{run.id}")
    run.records_quarantined += len(bad)


def _split_rules(p: Pipeline, columns) -> tuple[list, list]:
    pre = [r for r in p.quality_rules if r.get("when") == "before_transform"]
    post = [r for r in p.quality_rules if r.get("when") != "before_transform"]
    return pre, post


def st_validate(db: Session, p: Pipeline, run: PipelineRun) -> str:
    df = lake.read_parquet(_staging(run, "extract"))
    src = db.get(Source, p.source_id)
    df, invalid, errs = coerce_to_schema(df, src.schema or [])
    pre, _ = _split_rules(p, df.columns)
    res = run_checks(df, pre, catalog.loader(db, p.workspace_id)) if pre else None
    bad_mask = invalid | (res.failed_mask if res is not None else False)
    if res is not None and p.failure_action == "stop" and res.blocking_failures():
        _put_json(run, "pre_quality", res.results)
        raise StageError("Validation rules failed and the pipeline is set to stop: " + "; ".join(f"{r['rule']}: {r['message']}" for r in res.blocking_failures()))
    _quarantine(db, p, run, df[bad_mask], "validation: " + (", ".join(f"{k} type ({v})" for k, v in errs.items()) or "pre-transform rule"))
    good = df[~bad_mask]
    lake.write_parquet(good, _staging(run, "validated"))
    _put_json(run, "pre_quality", res.results if res is not None else [])
    return f"{len(good)} valid rows, {int(bad_mask.sum())} quarantined" + (f" (type errors: {errs})" if errs else "")


def st_transform(db: Session, p: Pipeline, run: PipelineRun) -> str:
    df = lake.read_parquet(_staging(run, "validated"))
    tr = db.get(Transformation, p.transformation_id) if p.transformation_id else None
    if tr:
        df, trace = run_steps(df, tr.steps, catalog.loader(db, p.workspace_id), trace=True)
        _put_json(run, "transform_trace", trace)
        msg = f"applied '{tr.name}' v{tr.version} ({len(tr.steps)} steps) -> {len(df)} rows"
    else:
        msg = "no transformation configured; passing rows through"
    lake.write_parquet(df, _staging(run, "transformed"))
    return msg


def st_load(db: Session, p: Pipeline, run: PipelineRun) -> str:
    df = lake.read_parquet(_staging(run, "transformed"))
    _, post = _split_rules(p, df.columns)
    ds = catalog.get_or_create(db, p.workspace_id, p.target_zone, p.target_dataset, description=p.description or f"Output of pipeline '{p.name}'", is_demo=p.is_demo)
    baseline = None
    if any(r.get("type") == "distribution" for r in post) and ds.current_version:
        baseline = catalog.load(db, ds)
    res = run_checks(df, post, catalog.loader(db, p.workspace_id), baseline=baseline)
    _put_json(run, "post_quality", {"results": res.results, "score": res.score})
    if p.failure_action == "stop" and res.blocking_failures():
        raise StageError("Quality rules failed and the pipeline is set to stop: " + "; ".join(f"{r['rule']}: {r['message']}" for r in res.blocking_failures()))
    row_rules_failed = res.failed_mask
    _quarantine(db, p, run, df[row_rules_failed], "quality rule failure")
    good = df[~row_rules_failed]
    dv, _ = catalog.write_version(db, ds, good, f"pipeline_run:{run.id}", partition_by=p.partition_by)
    run.records_written = len(good)
    run.dataset_version_id = dv.id
    catalog.add_edge(db, p.workspace_id, f"pipeline:{p.id}", f"dataset:{ds.id}", "load")
    return f"wrote {len(good)} rows to {p.target_zone}.{p.target_dataset} v{dv.version}" + (f" ({len(dv.partitions)} partitions)" if dv.partitions else "")


def st_quality_report(db: Session, p: Pipeline, run: PipelineRun) -> str:
    pre = _get_json(run, "pre_quality") or []
    post = (_get_json(run, "post_quality") or {}).get("results", [])
    if "load" not in TEMPLATES.get(p.template, TEMPLATES["batch_etl"])["stages"]:
        df = lake.read_parquet(_staging(run, "validated"))
        post = run_checks(df, [r for r in p.quality_rules if r.get("when") != "before_transform"], catalog.loader(db, p.workspace_id)).results
    results = pre + post
    score = round(100 * sum(r["pass_rate"] for r in results) / len(results), 2) if results else 100.0
    rows = run.records_read or 0
    db.add(QualityReport(workspace_id=p.workspace_id, pipeline_id=p.id, run_id=run.id, dataset_name=f"{p.target_zone}.{p.target_dataset}", score=score,
                         rows_checked=rows, rows_failed=run.records_quarantined, results=results))
    run.quality_score = score
    QUALITY_SCORE.labels(pipeline=p.name).set(score)
    failed = [r["rule"] for r in results if not r["passed"]]
    return f"quality score {score}/100 across {len(results)} rules" + (f"; failing: {failed}" if failed else "")


def st_refresh(db: Session, p: Pipeline, run: PipelineRun) -> str:
    from .analytics import invalidate

    invalidate(p.workspace_id)
    if p.transformation_id:
        catalog.add_edge(db, p.workspace_id, f"transformation:{p.transformation_id}", f"pipeline:{p.id}", "transform")
    src = db.get(Source, p.source_id) if p.source_id else None
    if src:
        try:
            raw = catalog.resolve(db, p.workspace_id, f"raw.{raw_dataset_name(src)}")
            catalog.add_edge(db, p.workspace_id, f"dataset:{raw.id}", f"pipeline:{p.id}", "extract")
        except LookupError:
            pass
    lake.store().delete_prefix(f"ws{run.workspace_id}/_staging/run{run.id}")
    return "analytics cache refreshed, lineage updated, staging cleaned"


STAGE_FUNCS = {"extract": st_extract, "validate": st_validate, "transform": st_transform, "load": st_load, "quality_report": st_quality_report, "refresh": st_refresh}


def run_stage(db: Session, run_id: int, stage: str) -> dict:
    run = db.get(PipelineRun, run_id)
    p = db.get(Pipeline, run.pipeline_id)
    stages = TEMPLATES.get(p.template, TEMPLATES["batch_etl"])["stages"]
    if stage not in stages:
        _log(db, run, stage, "skipped", "not part of template")
        return {"stage": stage, "status": "skipped"}
    if run.status in ("queued", "failed"):
        run.status = "running"
        run.started_at = run.started_at or utcnow()
        run.error = None
    _log(db, run, stage, "running")
    t0 = time.perf_counter()
    try:
        msg = STAGE_FUNCS[stage](db, p, run)
        db.commit()
    except Exception as e:
        db.rollback()
        run = db.get(PipelineRun, run_id)
        ms = round((time.perf_counter() - t0) * 1000, 1)
        err = str(e) if isinstance(e, StageError) else f"{type(e).__name__}: {e}"
        _log(db, run, stage, "failed", err, ms)
        if not isinstance(e, StageError):
            log.error("stage %s failed: %s", stage, traceback.format_exc())
        raise StageError(err)
    _log(db, run, stage, "success", msg, round((time.perf_counter() - t0) * 1000, 1))
    if stage == stages[-1]:
        finish(db, run, "success")
    return {"stage": stage, "status": "success", "message": msg}


def finish(db: Session, run: PipelineRun, status: str, error: str | None = None):
    run.status = status
    run.error = error
    run.finished_at = utcnow()
    if run.started_at:
        run.duration_ms = (run.finished_at - run.started_at).total_seconds() * 1000
        PIPELINE_DURATION.observe(run.duration_ms / 1000)
    p = db.get(Pipeline, run.pipeline_id)
    PIPELINE_RUNS.labels(mode=p.mode, status=status).inc()
    if status == "failed":
        notify_failure(db, p, run)
    db.commit()


def notify_failure(db: Session, p: Pipeline, run: PipelineRun):
    db.add(Notification(workspace_id=p.workspace_id, level="error", title=f"Pipeline '{p.name}' failed (run #{run.id}, attempt {run.attempt})",
                        body=(run.error or "")[:1000], link=f"/runs/{run.id}"))
    db.commit()
    hook = os.getenv("ALERT_WEBHOOK_URL")
    if hook:
        try:
            httpx.post(hook, json={"text": f"DataPulse: pipeline '{p.name}' failed: {run.error}"}, timeout=5)
        except Exception as e:
            log.warning("webhook failed: %s", e)


def execute_run(run_id: int, sleep=time.sleep):
    """Run every stage locally, retrying the whole run up to pipeline.retries times."""
    db = SessionLocal()
    try:
        run = db.get(PipelineRun, run_id)
        p = db.get(Pipeline, run.pipeline_id)
        stages = TEMPLATES.get(p.template, TEMPLATES["batch_etl"])["stages"]
        while True:
            try:
                for st in stages:
                    run_stage(db, run_id, st)
                return
            except StageError as e:
                run = db.get(PipelineRun, run_id)
                if run.attempt <= p.retries:
                    run.attempt += 1
                    run.records_quarantined = 0
                    _log(db, run, "extract", "pending", f"retrying after failure (attempt {run.attempt} of {p.retries + 1})")
                    db.commit()
                    sleep(p.retry_delay_s)
                    continue
                finish(db, run, "failed", str(e))
                lake.store().delete_prefix(f"ws{run.workspace_id}/_staging/run{run.id}")
                return
    finally:
        db.close()


def create_run(db: Session, p: Pipeline, trigger: str, orchestrator: str = "local") -> PipelineRun:
    run = PipelineRun(workspace_id=p.workspace_id, pipeline_id=p.id, trigger=trigger, orchestrator=orchestrator,
                      stage_logs=[{"stage": s, "status": "pending", "message": "", "ms": None, "records": None, "at": None} for s in TEMPLATES.get(p.template, TEMPLATES["batch_etl"])["stages"]])
    db.add(run)
    db.commit()
    return run


def trigger(db: Session, p: Pipeline, trigger_kind: str = "manual", background: bool = True) -> PipelineRun:
    """Trigger via Airflow when configured (it calls back per stage), otherwise run locally."""
    from . import airflow

    if settings.airflow_url and trigger_kind != "seed":
        run = create_run(db, p, trigger_kind, "airflow")
        try:
            run.airflow_run_id = airflow.trigger_dag(p, run)
            db.commit()
            return run
        except Exception as e:
            log.warning("Airflow trigger failed (%s); running locally", e)
            run.orchestrator = "local"
            db.commit()
    else:
        run = create_run(db, p, trigger_kind)
    if background:
        threading.Thread(target=execute_run, args=(run.id,), daemon=True).start()
    else:
        execute_run(run.id)
    return run


class LocalScheduler:
    """Cron-style scheduler for local runs when Airflow is not configured."""

    def __init__(self):
        self.thread: threading.Thread | None = None
        self.stop = threading.Event()
        self.last: dict[int, float] = {}

    def start(self):
        if settings.airflow_url or self.thread:
            return
        self.thread = threading.Thread(target=self._loop, daemon=True)
        self.thread.start()

    def _loop(self):
        from croniter import croniter

        presets = {"@hourly": "0 * * * *", "@daily": "0 0 * * *", "@every_15m": "*/15 * * * *", "@every_5m": "*/5 * * * *"}
        while not self.stop.wait(30):
            db = SessionLocal()
            try:
                for p in db.scalars(select(Pipeline).where(Pipeline.mode == "batch", Pipeline.active.is_(True), Pipeline.schedule.is_not(None))):
                    expr = presets.get(p.schedule, p.schedule)
                    try:
                        prev = croniter(expr, utcnow()).get_prev(float)
                    except Exception:
                        continue
                    if self.last.get(p.id, 0) < prev and time.time() - prev < 120:
                        self.last[p.id] = prev
                        trigger(db, p, "schedule")
            except Exception:
                log.exception("scheduler tick failed")
            finally:
                db.close()


scheduler = LocalScheduler()

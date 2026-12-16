"""Ingestion engine: source -> field mapping -> type validation -> dedupe -> quarantine -> raw zone.

Idempotent: re-ingesting identical data does not create a new dataset version. Transient connector
failures are retried with exponential backoff.
"""
import logging
import time

import pandas as pd
from sqlalchemy.orm import Session

from ..connectors.base import ConnectorError, read_source
from ..metrics import INGESTED_RECORDS
from ..models import IngestionRun, Source, utcnow
from . import catalog
from .schema import apply_mapping, coerce_to_schema, duplicate_mask, infer_schema, safe_ident

log = logging.getLogger("datapulse.ingestion")
RETRYABLE = ("rest_api", "postgres", "kafka")


def raw_dataset_name(src: Source) -> str:
    return safe_ident(src.config.get("target_dataset") or src.name)


def prepare(src: Source, df: pd.DataFrame) -> dict:
    """Mapping, schema coercion and dedupe. Returns frames and counts (no writes)."""
    df = apply_mapping(df, src.field_mapping)
    schema = src.schema or [{"name": c["name"], "type": c["type"]} for c in infer_schema(df)]
    df, invalid, col_errors = coerce_to_schema(df, schema)
    dup = duplicate_mask(df, src.config.get("dedupe_keys"))
    dup &= ~invalid
    good = df[~invalid & ~dup]
    bad = df[invalid].copy()
    if len(bad):
        bad["_error"] = "type validation failed: " + ", ".join(f"{k} ({v})" for k, v in col_errors.items())
    return {"good": good, "quarantine": bad, "duplicates": int(dup.sum()), "invalid": int(invalid.sum()), "column_errors": col_errors, "schema": schema}


def preview(src: Source, limit: int = 50) -> dict:
    raw = read_source(src, limit=limit, preview=True)
    if raw.empty:
        return {"rows": [], "schema": [], "stats": {"read": 0}}
    inferred = infer_schema(apply_mapping(raw, src.field_mapping))
    p = prepare(src, raw)
    sample = p["good"].head(20).astype(object).where(p["good"].head(20).notna(), None)
    return {
        "source_columns": list(raw.columns),
        "schema": inferred,
        "rows": [{k: (v.isoformat() if hasattr(v, "isoformat") else v) for k, v in r.items()} for r in sample.to_dict("records")],
        "stats": {"read": len(raw), "valid": len(p["good"]), "invalid": p["invalid"], "duplicates": p["duplicates"], "column_errors": p["column_errors"],
                  "malformed_messages": raw.attrs.get("malformed", 0)},
        "target_dataset": f"raw.{raw_dataset_name(src)}",
    }


def ingest(db: Session, src: Source, retries: int = 3, sleep=time.sleep) -> IngestionRun:
    run = IngestionRun(workspace_id=src.workspace_id, source_id=src.id, status="running")
    db.add(run)
    db.commit()
    t0 = time.perf_counter()
    try:
        attempt = 0
        while True:
            attempt += 1
            try:
                raw = read_source(src)
                break
            except ConnectorError as e:
                if src.source_type not in RETRYABLE or attempt >= retries:
                    raise
                log.warning("ingest %s attempt %d failed: %s", src.name, attempt, e)
                sleep(min(2 ** attempt, 20))
        run.attempts = attempt
        run.records_read = len(raw)
        p = prepare(src, raw)
        run.records_valid, run.duplicates, run.quarantined = len(p["good"]), p["duplicates"], p["invalid"] + int(raw.attrs.get("malformed", 0))
        name = raw_dataset_name(src)
        ds = catalog.get_or_create(db, src.workspace_id, "raw", name, description=f"Raw data ingested from source '{src.name}'", is_demo=src.is_demo)
        dv, created = catalog.write_version(db, ds, p["good"], f"ingestion_run:{run.id}", skip_if_unchanged=True)
        run.records_written = len(p["good"]) if created else 0
        run.dataset_id = ds.id
        if len(p["quarantine"]):
            q = catalog.get_or_create(db, src.workspace_id, "quarantine", f"{name}_rejected", description=f"Records from '{src.name}' that failed validation")
            catalog.write_version(db, q, p["quarantine"].astype(str), f"ingestion_run:{run.id}")
        catalog.add_edge(db, src.workspace_id, f"source:{src.id}", f"dataset:{ds.id}", "ingestion")
        if not src.schema:
            src.schema = p["schema"]
        src.status, src.last_success_at, src.last_error = "active", utcnow(), None
        run.status = "success" if created else "skipped_unchanged"
        INGESTED_RECORDS.labels(source_type=src.source_type).inc(run.records_written)
    except Exception as e:
        db.rollback()
        run = db.get(IngestionRun, run.id)
        src = db.get(Source, src.id)
        run.status, run.error = "failed", str(e)[:1000]
        src.status, src.last_error = "error", str(e)[:500]
        log.warning("ingestion failed for %s: %s", src.name, e)
    run.finished_at = utcnow()
    run.duration_ms = round((time.perf_counter() - t0) * 1000, 1)
    db.commit()
    return run

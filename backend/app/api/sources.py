import threading
from pathlib import Path

from fastapi import APIRouter, Depends, File, Form, HTTPException, UploadFile
from pydantic import BaseModel, Field
from sqlalchemy import select
from sqlalchemy.orm import Session

from .. import lake
from ..config import get_settings
from ..connectors.base import SOURCE_TYPES, ConnectorError, upload_key
from ..db import SessionLocal, get_db
from ..models import IngestionRun, Source
from ..security import ENGINEER, VIEWER, Ctx, audit, decrypt_json, encrypt_json, redact
from ..services.ingestion import ingest, preview, raw_dataset_name
from ..services.schema import TYPES

router = APIRouter(prefix="/sources", tags=["sources & ingestion"])
settings = get_settings()
UPLOAD_EXT = {".csv": "csv_upload", ".json": "json_upload", ".ndjson": "json_upload", ".jsonl": "json_upload"}


def out(s: Source) -> dict:
    secret_keys = sorted(decrypt_json(s.secret_config).keys()) if s.secret_config else []
    return {"id": s.id, "name": s.name, "description": s.description, "source_type": s.source_type, "config": redact(s.config),
            "secrets_set": secret_keys,  # names only — values are never returned
            "schema": s.schema, "field_mapping": s.field_mapping, "refresh_schedule": s.refresh_schedule, "status": s.status,
            "last_success_at": s.last_success_at.isoformat() if s.last_success_at else None, "last_error": s.last_error, "is_demo": s.is_demo,
            "target_dataset": f"raw.{raw_dataset_name(s)}", "created_at": s.created_at.isoformat()}


def _get(db, ctx, sid) -> Source:
    s = db.get(Source, sid)
    if not s or s.workspace_id != ctx.ws_id:
        raise HTTPException(404, "Source not found")
    return s


class SourceIn(BaseModel):
    name: str = Field(min_length=2, max_length=128)
    description: str = ""
    source_type: str
    config: dict = {}
    secrets: dict | None = None  # e.g. {"password": "..."} or {"headers": {"Authorization": "..."}}
    refresh_schedule: str | None = None
    field_mapping: dict = {}
    schema: list | None = None


class SourcePatch(BaseModel):
    description: str | None = None
    config: dict | None = None
    secrets: dict | None = None
    refresh_schedule: str | None = None
    field_mapping: dict | None = None
    schema: list | None = None
    status: str | None = Field(default=None, pattern="^(active|paused|draft)$")


def _validate(body):
    if getattr(body, "schema", None):
        for c in body.schema:
            if c.get("type") not in TYPES:
                raise HTTPException(422, f"schema type for {c.get('name')} must be one of {TYPES}")
    cfg = getattr(body, "config", None) or {}
    for k in cfg:
        if any(h in k.lower() for h in ("password", "secret", "token", "api_key")):
            raise HTTPException(422, f"Put credential '{k}' in 'secrets', not 'config' (secrets are encrypted and never returned)")


@router.get("")
def list_sources(ctx: Ctx = Depends(VIEWER), db: Session = Depends(get_db)):
    return [out(s) for s in db.scalars(select(Source).where(Source.workspace_id == ctx.ws_id).order_by(Source.id))]


@router.get("/types")
def types(ctx: Ctx = Depends(VIEWER)):
    return {"types": SOURCE_TYPES, "column_types": TYPES, "kafka_enabled": settings.kafka_enabled}


@router.post("", status_code=201)
def create(body: SourceIn, ctx: Ctx = Depends(ENGINEER), db: Session = Depends(get_db)):
    if body.source_type not in SOURCE_TYPES:
        raise HTTPException(422, f"source_type must be one of {SOURCE_TYPES}")
    _validate(body)
    if db.scalar(select(Source).where(Source.workspace_id == ctx.ws_id, Source.name == body.name)):
        raise HTTPException(409, "A source with this name exists")
    s = Source(workspace_id=ctx.ws_id, name=body.name, description=body.description, source_type=body.source_type, config=body.config,
               secret_config=encrypt_json(body.secrets) if body.secrets else None, refresh_schedule=body.refresh_schedule,
               field_mapping=body.field_mapping, schema=body.schema, created_by=ctx.user.id)
    db.add(s)
    db.commit()
    audit(db, ctx, "source.create", f"source:{s.id}", {"type": s.source_type, "config": body.config})
    return out(s)


@router.post("/upload", status_code=201)
async def upload(file: UploadFile = File(...), name: str = Form(...), description: str = Form(""), records_path: str = Form(""),
                 ctx: Ctx = Depends(ENGINEER), db: Session = Depends(get_db)):
    fname = Path(file.filename or "").name
    ext = Path(fname).suffix.lower()
    if ext not in UPLOAD_EXT:
        raise HTTPException(415, f"Allowed file types: {sorted(UPLOAD_EXT)} (Parquet datasets can be produced by pipelines)")
    data = await file.read(settings.max_upload_mb * 1024 * 1024 + 1)
    if len(data) > settings.max_upload_mb * 1024 * 1024:
        raise HTTPException(413, f"File exceeds {settings.max_upload_mb} MB")
    try:
        data.decode("utf-8")
    except UnicodeDecodeError:
        raise HTTPException(415, "Files must be UTF-8 text")
    if db.scalar(select(Source).where(Source.workspace_id == ctx.ws_id, Source.name == name)):
        raise HTTPException(409, "A source with this name exists")
    key = upload_key(ctx.ws_id, fname)
    lake.store().put(key, data)
    cfg = {"file_key": key, "filename": fname, "size_bytes": len(data)}
    if records_path:
        cfg["records_path"] = records_path
    s = Source(workspace_id=ctx.ws_id, name=name, description=description, source_type=UPLOAD_EXT[ext], config=cfg, created_by=ctx.user.id)
    db.add(s)
    db.commit()
    audit(db, ctx, "source.upload", f"source:{s.id}", {"file": fname, "bytes": len(data)})
    return out(s)


@router.get("/{sid}")
def get(sid: int, ctx: Ctx = Depends(VIEWER), db: Session = Depends(get_db)):
    return out(_get(db, ctx, sid))


@router.patch("/{sid}")
def patch(sid: int, body: SourcePatch, ctx: Ctx = Depends(ENGINEER), db: Session = Depends(get_db)):
    s = _get(db, ctx, sid)
    _validate(body)
    ch = body.model_dump(exclude_none=True)
    if "secrets" in ch:
        s.secret_config = encrypt_json({**decrypt_json(s.secret_config), **ch.pop("secrets")})
    if "config" in ch:
        s.config = {**s.config, **ch.pop("config")}
    for k, v in ch.items():
        setattr(s, k, v)
    db.commit()
    audit(db, ctx, "source.update", f"source:{s.id}", body.model_dump(exclude_none=True))
    return out(s)


@router.delete("/{sid}", status_code=204)
def delete(sid: int, ctx: Ctx = Depends(ENGINEER), db: Session = Depends(get_db)):
    s = _get(db, ctx, sid)
    db.delete(s)
    db.commit()
    audit(db, ctx, "source.delete", f"source:{sid}")


@router.post("/{sid}/preview")
def do_preview(sid: int, ctx: Ctx = Depends(ENGINEER), db: Session = Depends(get_db)):
    s = _get(db, ctx, sid)
    try:
        return preview(s)
    except ConnectorError as e:
        raise HTTPException(422, f"Preview failed: {e}")
    except Exception as e:
        raise HTTPException(422, f"Preview failed: {type(e).__name__}: {str(e)[:200]}")


@router.post("/{sid}/activate")
def activate(sid: int, ctx: Ctx = Depends(ENGINEER), db: Session = Depends(get_db)):
    """Activate a source after previewing it, and run the first ingestion."""
    s = _get(db, ctx, sid)
    s.status = "active"
    db.commit()
    return ingest_now(sid, ctx, db)


@router.post("/{sid}/ingest", status_code=202)
def ingest_now(sid: int, ctx: Ctx = Depends(ENGINEER), db: Session = Depends(get_db)):
    s = _get(db, ctx, sid)
    if s.status == "paused":
        raise HTTPException(409, "Source is paused")

    def work(src_id):
        d = SessionLocal()
        try:
            ingest(d, d.get(Source, src_id))
        finally:
            d.close()

    threading.Thread(target=work, args=(s.id,), daemon=True).start()
    audit(db, ctx, "source.ingest", f"source:{s.id}")
    return {"queued": True, "source_id": s.id}


@router.get("/{sid}/runs")
def runs(sid: int, ctx: Ctx = Depends(VIEWER), db: Session = Depends(get_db)):
    _get(db, ctx, sid)
    return [run_out(r) for r in db.scalars(select(IngestionRun).where(IngestionRun.source_id == sid).order_by(IngestionRun.id.desc()).limit(50))]


def run_out(r: IngestionRun) -> dict:
    return {"id": r.id, "source_id": r.source_id, "status": r.status, "records_read": r.records_read, "records_valid": r.records_valid, "duplicates": r.duplicates,
            "quarantined": r.quarantined, "records_written": r.records_written, "attempts": r.attempts, "dataset_id": r.dataset_id, "error": r.error,
            "started_at": r.started_at.isoformat(), "finished_at": r.finished_at.isoformat() if r.finished_at else None, "duration_ms": r.duration_ms}

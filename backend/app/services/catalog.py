"""Dataset catalogue: versions, schema, partitions, retention, loading and lineage edges."""
import hashlib
import logging

import pandas as pd
from sqlalchemy import select
from sqlalchemy.orm import Session

from .. import lake
from ..models import Dataset, DatasetVersion, LineageEdge, StreamAggregate, utcnow
from .schema import infer_schema

log = logging.getLogger("datapulse.catalog")
ZONE_PRIORITY = {"curated": 3, "cleaned": 2, "raw": 1, "stream": 4, "quarantine": 0}


def frame_hash(df: pd.DataFrame) -> str:
    h = hashlib.sha256()
    h.update(",".join(map(str, df.columns)).encode())
    h.update(pd.util.hash_pandas_object(df.astype(str), index=False).values.tobytes())
    return h.hexdigest()


def get_or_create(db: Session, ws_id: int, zone: str, name: str, **kw) -> Dataset:
    ds = db.scalar(select(Dataset).where(Dataset.workspace_id == ws_id, Dataset.zone == zone, Dataset.name == name))
    if not ds:
        ds = Dataset(workspace_id=ws_id, zone=zone, name=name, **kw)
        db.add(ds)
        db.flush()
    return ds


def write_version(db: Session, ds: Dataset, df: pd.DataFrame, produced_by: str, partition_by: str | None = None, skip_if_unchanged: bool = False) -> tuple[DatasetVersion | None, bool]:
    """Persist df as a new dataset version. Returns (version, created). Idempotent when skip_if_unchanged."""
    h = frame_hash(df)
    if skip_if_unchanged and ds.current_version:
        cur = db.scalar(select(DatasetVersion).where(DatasetVersion.dataset_id == ds.id, DatasetVersion.version == ds.current_version))
        if cur and cur.content_hash == h:
            return cur, False
    v = ds.current_version + 1
    prefix = lake.dataset_prefix(ds.workspace_id, ds.zone, ds.name, v)
    info = lake.write_parquet(df, prefix, partition_by or ds.partition_by)
    schema = [{k: c[k] for k in ("name", "type", "nullable", "null_fraction", "distinct")} for c in infer_schema(df)]
    dv = DatasetVersion(dataset_id=ds.id, version=v, path=prefix, rows=len(df), size_bytes=info["bytes"], schema=schema, partitions=info["partitions"], produced_by=produced_by, content_hash=h)
    db.add(dv)
    ds.current_version, ds.schema, ds.row_count, ds.size_bytes = v, schema, len(df), info["bytes"]
    ds.partitions, ds.last_updated = info["partitions"], utcnow()
    if partition_by:
        ds.partition_by = partition_by
    db.flush()
    enforce_retention(db, ds)
    return dv, True


def enforce_retention(db: Session, ds: Dataset):
    """Keep the newest `keep_versions` versions and drop versions older than retention_days (never the current one)."""
    versions = list(db.scalars(select(DatasetVersion).where(DatasetVersion.dataset_id == ds.id).order_by(DatasetVersion.version.desc())))
    cutoff = utcnow() - pd.Timedelta(days=ds.retention_days)
    for i, v in enumerate(versions):
        if v.version == ds.current_version:
            continue
        if i >= ds.keep_versions or v.created_at < cutoff:
            lake.store().delete_prefix(v.path)
            db.delete(v)


def load(db: Session, ds: Dataset, version: int | None = None, limit: int | None = None) -> pd.DataFrame:
    if ds.storage == "stream":
        pid = next((int(t.split(":")[1]) for t in ds.tags if t.startswith("pipeline:")), -1)
        q = select(StreamAggregate).where(StreamAggregate.workspace_id == ds.workspace_id, StreamAggregate.pipeline_id == pid).order_by(StreamAggregate.window_start.desc())
        if limit:
            q = q.limit(limit)
        rows = [{"window_start": a.window_start, "window_end": a.window_end, "group_key": a.group_key, **a.metrics} for a in db.scalars(q)]
        return pd.DataFrame(rows)
    v = version or ds.current_version
    if not v:
        return pd.DataFrame()
    dv = db.scalar(select(DatasetVersion).where(DatasetVersion.dataset_id == ds.id, DatasetVersion.version == v))
    if not dv:
        raise LookupError(f"Version {v} of {ds.name} not found (it may have been removed by retention)")
    return lake.read_parquet(dv.path, limit=limit)


def resolve(db: Session, ws_id: int, ref: str) -> Dataset:
    """Find a dataset by 'name' or 'zone.name' inside a workspace (highest zone wins for bare names)."""
    zone, _, name = ref.rpartition(".")
    q = select(Dataset).where(Dataset.workspace_id == ws_id, Dataset.name == name)
    if zone:
        q = q.where(Dataset.zone == zone)
    cands = list(db.scalars(q))
    if not cands:
        raise LookupError(f"Dataset '{ref}' not found in this workspace")
    return max(cands, key=lambda d: ZONE_PRIORITY.get(d.zone, 0))


def loader(db: Session, ws_id: int):
    cache: dict[str, pd.DataFrame] = {}

    def _load(ref: str) -> pd.DataFrame:
        if ref not in cache:
            cache[ref] = load(db, resolve(db, ws_id, ref))
        return cache[ref]
    return _load


def add_edge(db: Session, ws_id: int, src: str, dst: str, label: str = ""):
    if not db.scalar(select(LineageEdge).where(LineageEdge.workspace_id == ws_id, LineageEdge.src == src, LineageEdge.dst == dst)):
        db.add(LineageEdge(workspace_id=ws_id, src=src, dst=dst, label=label))
        db.flush()

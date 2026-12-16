"""Data lake storage. MinIO (S3 API) when configured, otherwise a local directory with identical layout.

Layout:  {bucket}/ws{workspace_id}/{zone}/{dataset}/v{version}/[partition=value/]part-0000.parquet
Zones:   raw -> cleaned -> curated   (+ quarantine for failed records, _staging for in-flight Airflow stages)
"""
import io
import logging
import shutil
from pathlib import Path

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

from .config import get_settings

log = logging.getLogger("datapulse.lake")
settings = get_settings()
ZONES = ("raw", "cleaned", "curated", "quarantine")


class LocalStore:
    kind = "local"

    def __init__(self, root: str):
        self.root = Path(root)
        self.root.mkdir(parents=True, exist_ok=True)

    def put(self, key: str, data: bytes):
        p = self.root / key
        p.parent.mkdir(parents=True, exist_ok=True)
        p.write_bytes(data)

    def get(self, key: str) -> bytes:
        return (self.root / key).read_bytes()

    def list(self, prefix: str) -> list[tuple[str, int]]:
        base = self.root / prefix
        if not base.exists():
            return []
        return sorted((str(p.relative_to(self.root)).replace("\\", "/"), p.stat().st_size) for p in base.rglob("*") if p.is_file())

    def delete_prefix(self, prefix: str):
        p = self.root / prefix
        if p.exists():
            shutil.rmtree(p)

    def health(self) -> dict:
        return {"status": "healthy", "backend": "local", "path": str(self.root.resolve())}


class MinioStore:
    kind = "minio"

    def __init__(self):
        from minio import Minio

        self.bucket = settings.minio_bucket
        self.c = Minio(settings.minio_endpoint, access_key=settings.minio_access_key, secret_key=settings.minio_secret_key, secure=settings.minio_secure)
        if not self.c.bucket_exists(self.bucket):
            self.c.make_bucket(self.bucket)

    def put(self, key: str, data: bytes):
        self.c.put_object(self.bucket, key, io.BytesIO(data), len(data), content_type="application/octet-stream")

    def get(self, key: str) -> bytes:
        r = self.c.get_object(self.bucket, key)
        try:
            return r.read()
        finally:
            r.close()
            r.release_conn()

    def list(self, prefix: str) -> list[tuple[str, int]]:
        return sorted((o.object_name, o.size) for o in self.c.list_objects(self.bucket, prefix=prefix, recursive=True))

    def delete_prefix(self, prefix: str):
        from minio.deleteobjects import DeleteObject

        errs = self.c.remove_objects(self.bucket, [DeleteObject(k) for k, _ in self.list(prefix)])
        for e in errs:
            log.warning("delete error %s", e)

    def health(self) -> dict:
        self.c.bucket_exists(self.bucket)
        return {"status": "healthy", "backend": "minio", "endpoint": settings.minio_endpoint, "bucket": self.bucket}


_store = None


def store():
    global _store
    if _store is None:
        if settings.minio_endpoint:
            try:
                _store = MinioStore()
            except Exception as e:
                log.error("MinIO unavailable (%s); falling back to local lake", e)
                _store = LocalStore(settings.local_lake_dir)
        else:
            _store = LocalStore(settings.local_lake_dir)
    return _store


def dataset_prefix(ws_id: int, zone: str, name: str, version: int | None = None) -> str:
    p = f"ws{ws_id}/{zone}/{name}"
    return f"{p}/v{version}" if version is not None else p


def write_parquet(df: pd.DataFrame, prefix: str, partition_by: str | None = None, rows_per_file: int = 200_000) -> dict:
    """Write a DataFrame as one or more Parquet files. Returns {files, bytes, partitions}."""
    s = store()
    files, total, parts = 0, 0, []
    groups = [(None, df)]
    if partition_by and partition_by in df.columns and len(df):
        key = df[partition_by]
        if pd.api.types.is_datetime64_any_dtype(key):
            key = key.dt.strftime("%Y-%m-%d")
        groups = list(df.groupby(key.astype(str), sort=True))
    for val, g in groups:
        sub = f"{prefix}/{partition_by}={val}" if val is not None else prefix
        if val is not None:
            parts.append({"key": partition_by, "value": val, "rows": int(len(g))})
        for i in range(0, max(len(g), 1), rows_per_file):
            buf = io.BytesIO()
            pq.write_table(pa.Table.from_pandas(g.iloc[i:i + rows_per_file], preserve_index=False), buf, compression="snappy")
            data = buf.getvalue()
            s.put(f"{sub}/part-{i // rows_per_file:04d}.parquet", data)
            files += 1
            total += len(data)
    return {"files": files, "bytes": total, "partitions": parts}


def read_parquet(prefix: str, columns: list[str] | None = None, limit: int | None = None) -> pd.DataFrame:
    s = store()
    tables = []
    n = 0
    for key, _ in s.list(prefix):
        if not key.endswith(".parquet"):
            continue
        t = pq.read_table(io.BytesIO(s.get(key)), columns=columns)
        # restore hive-style partition column if it was split out
        rel = key[len(prefix):].strip("/").split("/")
        for seg in rel[:-1]:
            if "=" in seg:
                k, v = seg.split("=", 1)
                if k not in t.column_names:
                    t = t.append_column(k, pa.array([v] * t.num_rows))
        tables.append(t)
        n += t.num_rows
        if limit and n >= limit:
            break
    if not tables:
        return pd.DataFrame()
    df = pa.concat_tables(tables, promote_options="default").to_pandas()
    return df.head(limit) if limit else df


def size_of(prefix: str) -> int:
    return sum(sz for _, sz in store().list(prefix))

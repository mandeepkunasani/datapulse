"""DuckDB analytics over the lake's Parquet datasets, scoped to one workspace.

Each query gets a fresh in-memory DuckDB connection with the workspace's datasets registered as
Arrow tables. External file/network access is then disabled and configuration locked, so a query can
only see catalogued datasets of its own workspace. Queries are read-only (sqlguard), time-limited and
row-limited.
"""
import threading
import time
from collections import OrderedDict

import duckdb
import pandas as pd
import pyarrow as pa
from sqlalchemy import select
from sqlalchemy.orm import Session

from ..config import get_settings
from ..metrics import QUERIES, QUERY_LATENCY
from ..models import Dataset, Pipeline, PipelineRun, QualityReport
from . import catalog
from .sqlguard import UnsafeQuery, check_select

settings = get_settings()
_cache: "OrderedDict[tuple, pa.Table]" = OrderedDict()
_cache_lock = threading.Lock()
_CACHE_MAX = 64


class QueryError(Exception):
    pass


def invalidate(ws_id: int):
    with _cache_lock:
        for k in [k for k in _cache if k[0] == ws_id]:
            del _cache[k]


def _arrow(db: Session, ds: Dataset) -> pa.Table:
    key = (ds.workspace_id, ds.id, ds.current_version, int(time.time() // 3) if ds.storage == "stream" else 0)
    with _cache_lock:
        if key in _cache:
            _cache.move_to_end(key)
            return _cache[key]
    df = catalog.load(db, ds)
    t = pa.Table.from_pandas(df, preserve_index=False) if len(df.columns) else pa.table({"_empty": pa.array([], pa.int8())})
    with _cache_lock:
        _cache[key] = t
        while len(_cache) > _CACHE_MAX:
            _cache.popitem(last=False)
    return t


def table_names(db: Session, ws_id: int) -> dict[str, Dataset]:
    """SQL name -> dataset. Each dataset is available as `<zone>_<name>`; the bare name points at the highest zone."""
    out: dict[str, Dataset] = {}
    best: dict[str, Dataset] = {}
    for ds in db.scalars(select(Dataset).where(Dataset.workspace_id == ws_id)):
        if ds.storage == "lake" and not ds.current_version:
            continue
        out[f"{ds.zone}_{ds.name}"] = ds
        if ds.name not in best or catalog.ZONE_PRIORITY.get(ds.zone, 0) > catalog.ZONE_PRIORITY.get(best[ds.name].zone, 0):
            best[ds.name] = ds
    out.update(best)
    return out


def _meta_tables(db: Session, ws_id: int) -> dict[str, pd.DataFrame]:
    names = {p.id: p.name for p in db.scalars(select(Pipeline).where(Pipeline.workspace_id == ws_id))}
    runs = [{"run_id": r.id, "pipeline": names.get(r.pipeline_id), "status": r.status, "trigger": r.trigger, "attempt": r.attempt,
             "started_at": r.started_at, "finished_at": r.finished_at, "duration_s": (r.duration_ms or 0) / 1000, "records_read": r.records_read,
             "records_written": r.records_written, "records_quarantined": r.records_quarantined, "quality_score": r.quality_score}
            for r in db.scalars(select(PipelineRun).where(PipelineRun.workspace_id == ws_id))]
    qr = [{"pipeline": names.get(q.pipeline_id), "dataset": q.dataset_name, "score": q.score, "rows_checked": q.rows_checked, "rows_failed": q.rows_failed, "created_at": q.created_at}
          for q in db.scalars(select(QualityReport).where(QualityReport.workspace_id == ws_id))]
    return {"_pipeline_runs": pd.DataFrame(runs), "_quality_reports": pd.DataFrame(qr)}


def run_query(db: Session, ws_id: int, sql: str, max_rows: int | None = None, timeout_s: int | None = None) -> dict:
    max_rows = max_rows or settings.query_max_rows
    timeout_s = timeout_s or settings.query_timeout_s
    t0 = time.perf_counter()
    try:
        sql = check_select(sql)
    except UnsafeQuery as e:
        QUERIES.labels(status="rejected").inc()
        raise QueryError(str(e))
    con = duckdb.connect(":memory:")
    timer = None
    try:
        con.execute("SET threads TO 2")
        con.execute("SET memory_limit='1GB'")
        con.execute("SET TimeZone='UTC'")  # lake timestamps are naive UTC
        tables = table_names(db, ws_id)
        for name, ds in tables.items():
            con.register(name, _arrow(db, ds))
        for name, df in _meta_tables(db, ws_id).items():
            if len(df.columns):
                con.register(name, pa.Table.from_pandas(df, preserve_index=False))
        con.execute("SET enable_external_access = false")
        con.execute("SET lock_configuration = true")
        timer = threading.Timer(timeout_s, con.interrupt)
        timer.start()
        try:
            cur = con.execute(sql)
            cols = [d[0] for d in cur.description]
            rows = cur.fetchmany(max_rows + 1)
        except duckdb.InterruptException:
            QUERIES.labels(status="timeout").inc()
            raise QueryError(f"Query exceeded the {timeout_s}s timeout")
        except duckdb.Error as e:
            QUERIES.labels(status="error").inc()
            msg = str(e).split("\n")[0]
            raise QueryError(msg[:500])
    finally:
        if timer:
            timer.cancel()
        con.close()
    truncated = len(rows) > max_rows
    rows = rows[:max_rows]
    out_rows = [[(v.isoformat() if hasattr(v, "isoformat") else (float(v) if hasattr(v, "is_finite") else v)) for v in r] for r in rows]
    elapsed = (time.perf_counter() - t0)
    QUERIES.labels(status="ok").inc()
    QUERY_LATENCY.observe(elapsed)
    return {"columns": cols, "rows": out_rows, "row_count": len(out_rows), "truncated": truncated, "duration_ms": round(elapsed * 1000, 1)}


def referenced_tables(sql: str) -> set[str]:
    import sqlglot
    from sqlglot import exp

    try:
        return {t.name for t in sqlglot.parse_one(sql, read="duckdb").find_all(exp.Table)}
    except Exception:
        return set()

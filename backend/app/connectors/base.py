"""Source connectors. Each returns a pandas DataFrame of raw records.

Credentials live in Source.secret_config (Fernet-encrypted) and are decrypted only here.
"""
import ipaddress
import io
import json
import logging
import re
import socket
import uuid
from datetime import datetime, timedelta, timezone
from urllib.parse import urlparse

import httpx
import pandas as pd

from ..config import get_settings
from ..lake import store
from ..models import Source
from ..security import decrypt_json
from ..services.generators import Generator
from ..services.sqlguard import check_select

log = logging.getLogger("datapulse.connectors")
settings = get_settings()
SOURCE_TYPES = ("csv_upload", "json_upload", "rest_api", "synthetic", "postgres", "kafka")
IDENT = re.compile(r"^[A-Za-z_][A-Za-z0-9_]{0,62}$")


class ConnectorError(Exception):
    pass


def upload_key(ws_id: int, filename: str) -> str:
    return f"ws{ws_id}/_uploads/{uuid.uuid4().hex[:10]}_{re.sub(r'[^A-Za-z0-9._-]', '_', filename)[:100]}"


def _records_from_json(data, records_path: str | None):
    if records_path:
        for part in records_path.split("."):
            if isinstance(data, dict) and part in data:
                data = data[part]
            else:
                raise ConnectorError(f"records_path '{records_path}' not found in response")
    if isinstance(data, dict):
        data = [data]
    if not isinstance(data, list):
        raise ConnectorError("JSON must be an array of objects (or set records_path)")
    return data


def read_file(src: Source, limit: int | None) -> pd.DataFrame:
    key = src.config.get("file_key")
    if not key:
        raise ConnectorError("No file uploaded for this source")
    raw = store().get(key)
    if src.source_type == "csv_upload":
        return pd.read_csv(io.BytesIO(raw), dtype=str, keep_default_na=False, na_values=[""], nrows=limit, sep=src.config.get("delimiter", ","))
    text = raw.decode("utf-8")
    try:
        data = json.loads(text)
        rows = _records_from_json(data, src.config.get("records_path"))
    except json.JSONDecodeError:
        rows = [json.loads(line) for line in text.splitlines() if line.strip()]  # NDJSON
    df = pd.json_normalize(rows[:limit] if limit else rows, sep="_")
    return df


def _guard_url(url: str):
    u = urlparse(url)
    if u.scheme not in ("http", "https"):
        raise ConnectorError("Only http(s) URLs are allowed")
    if not u.hostname:
        raise ConnectorError("Invalid URL")
    if settings.allow_private_sources:
        return
    try:
        for info in socket.getaddrinfo(u.hostname, None):
            ip = ipaddress.ip_address(info[4][0])
            if ip.is_private or ip.is_loopback or ip.is_link_local or ip.is_reserved:
                raise ConnectorError("URL resolves to a private address; set ALLOW_PRIVATE_SOURCES=true to permit")
    except socket.gaierror:
        raise ConnectorError("Host not resolvable")


def make_client() -> httpx.Client:
    return httpx.Client(timeout=15, follow_redirects=False)


def read_rest(src: Source, limit: int | None, client: httpx.Client | None = None) -> pd.DataFrame:
    cfg = src.config
    url = cfg.get("url", "")
    _guard_url(url)
    headers = {**cfg.get("headers", {}), **decrypt_json(src.secret_config).get("headers", {})}
    rows: list = []
    page_param, max_pages = cfg.get("page_param"), int(cfg.get("max_pages", 1))
    own = client is None
    client = client or make_client()
    try:
        for page in range(1, max_pages + 1):
            params = dict(cfg.get("params", {}))
            if page_param:
                params[page_param] = page
            r = client.get(url, params=params, headers=headers)
            if r.status_code >= 400:
                raise ConnectorError(f"HTTP {r.status_code} from source")
            got = _records_from_json(r.json(), cfg.get("records_path"))
            rows.extend(got)
            if not got or (limit and len(rows) >= limit) or not page_param:
                break
    except httpx.HTTPError as e:
        raise ConnectorError(f"Request failed: {type(e).__name__}")
    finally:
        if own:
            client.close()
    return pd.json_normalize(rows[:limit] if limit else rows, sep="_")


def read_synthetic(src: Source, limit: int | None) -> pd.DataFrame:
    kind = src.config.get("kind", "sales")
    n = int(src.config.get("rows", 2000))
    if limit:
        n = min(n, limit)
    hours = int(src.config.get("hours", 24))
    g = Generator(kind, seed=src.config.get("seed"))
    end = datetime.now(timezone.utc).replace(tzinfo=None)
    return pd.DataFrame(g.batch(n, end - timedelta(hours=hours), end))


def read_postgres(src: Source, limit: int | None) -> pd.DataFrame:
    import psycopg2

    cfg = src.config
    secret = decrypt_json(src.secret_config)
    table, query = cfg.get("table"), cfg.get("query")
    if table:
        parts = table.split(".")
        if not all(IDENT.match(p) for p in parts) or len(parts) > 2:
            raise ConnectorError("Invalid table name")
        sql = f"SELECT * FROM {'.'.join(chr(34) + p + chr(34) for p in parts)}"
    elif query:
        sql = check_select(query, dialect="postgres")
    else:
        raise ConnectorError("Set either 'table' or 'query'")
    if limit:
        sql = f"SELECT * FROM ({sql}) AS q LIMIT {int(limit)}"
    try:
        conn = psycopg2.connect(host=cfg.get("host"), port=int(cfg.get("port", 5432)), dbname=cfg.get("database"), user=cfg.get("user"),
                                password=secret.get("password"), connect_timeout=5, options="-c statement_timeout=30000 -c default_transaction_read_only=on")
    except Exception as e:
        raise ConnectorError(f"Connection failed: {type(e).__name__}")
    try:
        conn.set_session(readonly=True, autocommit=False)
        with conn.cursor() as cur:
            cur.execute(sql)
            cols = [d[0] for d in cur.description]
            return pd.DataFrame(cur.fetchall(), columns=cols)
    except Exception as e:
        raise ConnectorError(f"Query failed: {str(e).splitlines()[0][:200]}")
    finally:
        conn.rollback()
        conn.close()


def read_kafka(src: Source, limit: int | None, preview: bool = False) -> pd.DataFrame:
    if not settings.kafka_enabled:
        raise ConnectorError("Kafka is not enabled (KAFKA_ENABLED=false)")
    from confluent_kafka import Consumer, TopicPartition

    topic = src.config.get("topic")
    if not topic:
        raise ConnectorError("topic is required")
    max_msgs = min(int(src.config.get("max_messages", 5000)), limit or 10**9)
    group = f"datapulse-preview-{uuid.uuid4().hex[:6]}" if preview else f"datapulse-source-{src.id}"
    c = Consumer({"bootstrap.servers": settings.kafka_bootstrap, "group.id": group, "auto.offset.reset": "earliest", "enable.auto.commit": False})
    rows, bad = [], 0
    try:
        c.subscribe([topic])
        idle = 0
        while len(rows) < max_msgs and idle < 5:
            msgs = c.consume(num_messages=500, timeout=1.0)
            if not msgs:
                idle += 1
                continue
            idle = 0
            for m in msgs:
                if m.error():
                    continue
                try:
                    rows.append(json.loads(m.value()))
                except Exception:
                    bad += 1
        if not preview and rows:
            c.commit(asynchronous=False)  # incremental: next ingestion continues after these offsets
    finally:
        c.close()
    df = pd.json_normalize(rows, sep="_")
    df.attrs["malformed"] = bad
    return df


def read_source(src: Source, limit: int | None = None, preview: bool = False) -> pd.DataFrame:
    t = src.source_type
    if t in ("csv_upload", "json_upload"):
        return read_file(src, limit)
    if t == "rest_api":
        return read_rest(src, limit)
    if t == "synthetic":
        return read_synthetic(src, limit)
    if t == "postgres":
        return read_postgres(src, limit)
    if t == "kafka":
        return read_kafka(src, limit, preview=preview)
    raise ConnectorError(f"Unknown source type {t}")

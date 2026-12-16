"""Demo workspace: users, sources, transformations, batch + streaming pipelines, dashboards.

Everything seeded is labelled as demo/synthetic. Batch pipelines are actually executed so the
dashboards show real processed output from the local pipeline, not hard-coded numbers.
"""
import io
import json
import logging
import os
import time

import httpx
import pandas as pd
from sqlalchemy import select
from sqlalchemy.orm import Session

from .. import lake
from ..config import get_settings
from ..models import Dashboard, Membership, Pipeline, SavedQuery, Source, Transformation, User, Workspace
from ..security import encrypt_json, hash_password
from . import catalog
from .generators import customers_rows, products_rows
from .ingestion import ingest
from .pipelines import trigger
from .schema import safe_ident
from .streaming import producer, streams

log = logging.getLogger("datapulse.seed")
settings = get_settings()

USERS = [
    ("admin@datapulse.local", "Ada Admin", "Admin@12345", "owner", True),
    ("engineer@datapulse.local", "Eli Engineer", "Engineer@12345", "engineer", False),
    ("analyst@datapulse.local", "Ana Analyst", "Analyst@12345", "analyst", False),
    ("viewer@datapulse.local", "Vic Viewer", "Viewer@12345", "viewer", False),
]


def _user(db, email, name, pw, superadmin=False):
    u = db.scalar(select(User).where(User.email == email))
    if not u:
        u = User(email=email, full_name=name, hashed_password=hash_password(pw), is_superadmin=superadmin)
        db.add(u)
        db.flush()
    return u


def seed_core(db: Session) -> tuple[Workspace, User]:
    ws = db.scalar(select(Workspace).where(Workspace.slug == "demo"))
    if not ws:
        ws = Workspace(name="Demo Analytics", slug="demo")
        db.add(ws)
        db.flush()
    admin = None
    for email, name, pw, role, su in USERS:
        u = _user(db, email, name, pw, su)
        admin = admin or u
        if not db.scalar(select(Membership).where(Membership.user_id == u.id, Membership.workspace_id == ws.id)):
            db.add(Membership(user_id=u.id, workspace_id=ws.id, role=role))
    fin = db.scalar(select(Workspace).where(Workspace.slug == "finance"))
    if not fin:
        fin = Workspace(name="Finance (isolated)", slug="finance")
        db.add(fin)
        db.flush()
        fu = _user(db, "finance@datapulse.local", "Fin Owner", "Finance@12345")
        db.add(Membership(user_id=fu.id, workspace_id=fin.id, role="owner"))
        db.add(Membership(user_id=admin.id, workspace_id=fin.id, role="owner"))
        ds = catalog.get_or_create(db, fin.id, "curated", "budget_lines", description="Finance-only demo data (synthetic). Not visible from the Demo workspace.", is_demo=True)
        catalog.write_version(db, ds, pd.DataFrame({"cost_center": ["CC-1", "CC-2", "CC-3"], "budget": [120000.0, 80000.0, 45000.0], "_synthetic": [True] * 3}), "seed")
    db.commit()
    return ws, admin


def _upload(ws_id: int, filename: str, data: bytes) -> str:
    from ..connectors.base import upload_key

    key = upload_key(ws_id, filename)
    lake.store().put(key, data)
    return key


def _source(db, ws, admin, name, stype, config, desc, secret=None, schedule=None) -> Source:
    s = db.scalar(select(Source).where(Source.workspace_id == ws.id, Source.name == name))
    if not s:
        s = Source(workspace_id=ws.id, name=name, source_type=stype, config=config, description=desc, is_demo=True, created_by=admin.id,
                   secret_config=encrypt_json(secret) if secret else None, refresh_schedule=schedule, status="active")
        db.add(s)
        db.commit()
    return s


def seed_sources(db: Session, ws: Workspace, admin: User) -> dict[str, Source]:
    out = {}
    pcsv = pd.DataFrame(products_rows()).to_csv(index=False).encode()
    out["products"] = _source(db, ws, admin, "Product catalog", "csv_upload", {"file_key": _upload(ws.id, "products.csv", pcsv), "filename": "products.csv", "dedupe_keys": ["product_id"]},
                              "Demo product master uploaded as CSV (synthetic).")
    out["customers"] = _source(db, ws, admin, "Customer master", "json_upload", {"file_key": _upload(ws.id, "customers.json", json.dumps({"data": customers_rows()}).encode()), "filename": "customers.json", "records_path": "data", "dedupe_keys": ["customer_id"]},
                               "Demo customer master uploaded as JSON (synthetic).")
    out["orders"] = _source(db, ws, admin, "Orders REST feed", "rest_api",
                            {"url": os.getenv("DEMO_FEED_URL", "http://127.0.0.1:8000/api/demo/feeds/orders"), "records_path": "data", "page_param": "page", "max_pages": 4, "params": {"page_size": 500}, "dedupe_keys": ["event_id"]},
                            "Paginated REST API serving synthetic orders (built-in demo feed).", secret={"headers": {"X-Demo-Api-Key": "demo-key-not-secret"}}, schedule="@hourly")
    out["web"] = _source(db, ws, admin, "Web clickstream", "synthetic", {"kind": "web", "rows": 6000, "hours": 24, "dedupe_keys": ["event_id"]}, "Synthetic website events generator.")
    out["iot"] = _source(db, ws, admin, "IoT sensors", "synthetic", {"kind": "iot", "rows": 6000, "hours": 24, "dedupe_keys": ["event_id"]}, "Synthetic IoT sensor generator (includes faulty readings).")
    if os.getenv("DEMO_PG_HOST"):
        out["crm"] = _source(db, ws, admin, "CRM database", "postgres",
                             {"host": os.getenv("DEMO_PG_HOST"), "port": int(os.getenv("DEMO_PG_PORT", "5432")), "database": os.getenv("DEMO_PG_DB", "crm"), "user": os.getenv("DEMO_PG_USER", "crm_reader"), "table": "public.accounts"},
                             "Read-only PostgreSQL connection to the demo CRM database.", secret={"password": os.getenv("DEMO_PG_PASSWORD", "")})
    if settings.kafka_enabled:
        out["kafka"] = _source(db, ws, admin, "Sales events topic", "kafka", {"topic": "sales.events", "max_messages": 5000, "dedupe_keys": ["event_id"]}, "Batch snapshot of the sales Kafka topic.")
    return out


def _transformation(db, ws, admin, name, desc, steps) -> Transformation:
    t = db.scalar(select(Transformation).where(Transformation.workspace_id == ws.id, Transformation.name == name))
    if not t:
        t = Transformation(workspace_id=ws.id, name=name, description=desc, steps=steps, created_by=admin.id)
        db.add(t)
        db.commit()
    return t


def seed_pipelines(db: Session, ws: Workspace, admin: User, src: dict[str, Source]) -> list[Pipeline]:
    t_sales = _transformation(db, ws, admin, "Sales enrichment", "Clean orders, compute revenue, enrich with product and customer attributes.", [
        {"type": "drop_null", "columns": ["quantity", "unit_price"]},
        {"type": "dedupe", "keys": ["event_id"]},
        {"type": "derive", "name": "revenue", "expression": "round(quantity * unit_price, 2)"},
        {"type": "join", "dataset": "product_catalog", "left_on": "product_id", "right_on": "product_id", "how": "left", "columns": ["product_name", "list_price"]},
        {"type": "join", "dataset": "customer_master", "left_on": "customer_id", "right_on": "customer_id", "how": "left", "columns": ["segment", "tier"]},
        {"type": "derive", "name": "discount_pct", "expression": "round((list_price - unit_price) / list_price * 100, 1)"},
        {"type": "datetime", "column": "event_time", "parts": ["date", "hour", "weekday"], "prefix": "order"},
        {"type": "rename", "mapping": {"event_time": "ordered_at"}},
    ])
    t_web = _transformation(db, ws, admin, "Web sessionization", "Roll page events up to sessions with engagement metrics.", [
        {"type": "derive", "name": "is_purchase", "expression": "if_else(event_type == 'purchase', 1, 0)"},
        {"type": "derive", "name": "is_cart", "expression": "if_else(event_type == 'add_to_cart', 1, 0)"},
        {"type": "group_by", "keys": ["session_id", "user_id", "device"], "aggregations": [
            {"column": "event_id", "func": "count", "alias": "events"}, {"column": "page", "func": "nunique", "alias": "pages"},
            {"column": "duration_ms", "func": "sum", "alias": "total_duration_ms"}, {"column": "event_time", "func": "min", "alias": "session_start"},
            {"column": "event_time", "func": "max", "alias": "session_end"}, {"column": "is_purchase", "func": "sum", "alias": "purchases"},
            {"column": "is_cart", "func": "sum", "alias": "cart_adds"}]},
        {"type": "derive", "name": "converted", "expression": "purchases > 0"},
        {"type": "datetime", "column": "session_start", "parts": ["date"], "prefix": "session"},
    ])
    t_iot = _transformation(db, ws, admin, "IoT hourly rollup", "Hourly sensor statistics per site.", [
        {"type": "datetime", "column": "event_time", "truncate": "hour", "output": "hour"},
        {"type": "group_by", "keys": ["sensor_id", "site", "hour"], "aggregations": [
            {"column": "temperature_c", "func": "mean", "alias": "avg_temp_c"}, {"column": "temperature_c", "func": "max", "alias": "max_temp_c"},
            {"column": "temperature_c", "func": "min", "alias": "min_temp_c"}, {"column": "humidity_pct", "func": "mean", "alias": "avg_humidity_pct"},
            {"column": "battery_pct", "func": "min", "alias": "min_battery_pct"}, {"column": "event_id", "func": "count", "alias": "readings"}]},
        {"type": "derive", "name": "avg_temp_c", "expression": "round(avg_temp_c, 2)"},
    ])

    def pipe(name, **kw):
        p = db.scalar(select(Pipeline).where(Pipeline.workspace_id == ws.id, Pipeline.name == name))
        if not p:
            p = Pipeline(workspace_id=ws.id, name=name, is_demo=True, created_by=admin.id, **kw)
            db.add(p)
            db.commit()
        return p

    batch = [
        pipe("Daily sales ETL", mode="batch", description="Orders REST feed -> enriched, partitioned sales fact table.", source_id=src["orders"].id, transformation_id=t_sales.id,
             target_dataset="sales_orders", target_zone="curated", partition_by="order_date", schedule="@hourly", failure_action="quarantine",
             quality_rules=[{"type": "not_null", "column": "order_id"}, {"type": "unique", "column": "event_id"},
                            {"type": "range", "column": "quantity", "params": {"min": 1, "max": 100}}, {"type": "range", "column": "unit_price", "params": {"min": 0, "max": 10000}},
                            {"type": "referential", "column": "product_id", "params": {"dataset": "product_catalog", "ref_column": "product_id"}},
                            {"type": "allowed_values", "column": "region", "params": {"values": ["north", "south", "east", "west"]}},
                            {"type": "distribution", "column": "revenue", "params": {"max_mean_shift_pct": 40}}]),
        pipe("Web sessions batch", mode="batch", description="Clickstream -> sessions with conversion metrics.", source_id=src["web"].id, transformation_id=t_web.id,
             target_dataset="web_sessions", target_zone="curated", partition_by="session_date", schedule="0 */2 * * *", failure_action="quarantine",
             quality_rules=[{"type": "not_null", "column": "session_id", "when": "before_transform"}, {"type": "type", "column": "duration_ms", "params": {"type": "integer"}, "when": "before_transform"},
                            {"type": "range", "column": "events", "params": {"min": 1}}, {"type": "row_count", "params": {"min": 10}}]),
        pipe("IoT sensor quality", mode="batch", description="Sensor readings -> range-validated hourly rollup; faulty readings quarantined.", source_id=src["iot"].id, transformation_id=t_iot.id,
             target_dataset="iot_hourly", target_zone="curated", schedule="@hourly", failure_action="quarantine",
             quality_rules=[{"type": "range", "column": "temperature_c", "params": {"min": -20, "max": 60}, "when": "before_transform", "name": "temperature within sensor spec"},
                            {"type": "range", "column": "humidity_pct", "params": {"min": 0, "max": 100}, "when": "before_transform"},
                            {"type": "schema", "params": {"columns": ["sensor_id", "site", "hour", "avg_temp_c", "readings"]}}]),
    ]
    streaming = [
        pipe("Real-time sales analytics", mode="streaming", description="Kafka sales.events -> revenue per category per minute.", target_dataset="stream_sales_by_category", target_zone="stream",
             stream_config={"kind": "sales", "topic": "sales.events", "window_seconds": 60, "watermark_seconds": 120}),
        pipe("Website activity analytics", mode="streaming", description="Kafka web.events -> sessions, events and purchases per device per minute.", target_dataset="stream_web_by_device", target_zone="stream",
             stream_config={"kind": "web", "topic": "web.events", "window_seconds": 60, "watermark_seconds": 120}),
        pipe("IoT sensor monitoring", mode="streaming", description="Kafka iot.events -> per-sensor temperature stats and anomalies every 30s.", target_dataset="stream_iot_by_sensor", target_zone="stream",
             stream_config={"kind": "iot", "topic": "iot.events", "window_seconds": 30, "watermark_seconds": 90}),
    ]
    for p in streaming:
        ds = catalog.get_or_create(db, ws.id, "stream", p.target_dataset, storage="stream", tags=[f"pipeline:{p.id}"], description=p.description, is_demo=True)
        catalog.add_edge(db, ws.id, f"pipeline:{p.id}", f"dataset:{ds.id}", "stream")
    db.commit()
    return batch + streaming


def seed_dashboards(db: Session, ws: Workspace, admin: User):
    if db.scalar(select(Dashboard).where(Dashboard.workspace_id == ws.id)):
        return
    W = lambda i, title, typ, sql, x=None, y=None, w=1: {"id": f"w{i}", "title": title, "type": typ, "sql": sql, "x": x, "y": y or [], "w": w}
    dashboards = [
        ("Sales & revenue", "Batch sales fact table plus the live per-minute stream.", [
            W(1, "Total revenue", "kpi", "SELECT round(sum(revenue), 2) AS revenue FROM sales_orders", y=["revenue"]),
            W(2, "Orders", "kpi", "SELECT count(DISTINCT order_id) AS orders FROM sales_orders", y=["orders"]),
            W(3, "Avg discount %", "kpi", "SELECT round(avg(discount_pct), 1) AS avg_discount FROM sales_orders", y=["avg_discount"]),
            W(4, "Revenue by category", "bar", "SELECT category, round(sum(revenue),2) AS revenue FROM sales_orders GROUP BY 1 ORDER BY 2 DESC", "category", ["revenue"]),
            W(5, "Revenue by hour of day", "line", "SELECT order_hour AS hour, round(sum(revenue),2) AS revenue FROM sales_orders GROUP BY 1 ORDER BY 1", "hour", ["revenue"], 2),
            W(6, "Top products", "table", "SELECT product_name, category, sum(quantity) AS units, round(sum(revenue),2) AS revenue FROM sales_orders GROUP BY 1,2 ORDER BY revenue DESC LIMIT 10", w=2),
            W(7, "Revenue by tier", "pie", "SELECT coalesce(tier,'unknown') AS tier, round(sum(revenue),2) AS revenue FROM sales_orders GROUP BY 1", "tier", ["revenue"]),
            W(8, "LIVE revenue per minute (stream)", "area", "SELECT strftime(window_start, '%H:%M') AS minute, round(sum(revenue),2) AS revenue FROM stream_sales_by_category WHERE window_start > now()::TIMESTAMP - INTERVAL 30 MINUTE GROUP BY window_start ORDER BY window_start", "minute", ["revenue"], 3),
        ]),
        ("User engagement", "Sessions from the web batch pipeline and live activity.", [
            W(1, "Sessions", "kpi", "SELECT count(*) AS sessions FROM web_sessions", y=["sessions"]),
            W(2, "Conversion rate %", "kpi", "SELECT round(100.0 * avg(CASE WHEN converted THEN 1 ELSE 0 END), 2) AS conversion FROM web_sessions", y=["conversion"]),
            W(3, "Avg pages / session", "kpi", "SELECT round(avg(pages), 2) AS pages FROM web_sessions", y=["pages"]),
            W(4, "Sessions by device", "bar", "SELECT device, count(*) AS sessions, sum(purchases) AS purchases FROM web_sessions GROUP BY 1 ORDER BY 2 DESC", "device", ["sessions", "purchases"]),
            W(5, "Session depth distribution", "bar", "SELECT events, count(*) AS sessions FROM web_sessions GROUP BY 1 ORDER BY 1", "events", ["sessions"], 2),
            W(6, "LIVE events per minute by device", "line", "SELECT strftime(window_start, '%H:%M') AS minute, sum(events) FILTER (WHERE group_key='desktop') AS desktop, sum(events) FILTER (WHERE group_key='mobile') AS mobile, sum(events) FILTER (WHERE group_key='tablet') AS tablet FROM stream_web_by_device WHERE window_start > now()::TIMESTAMP - INTERVAL 30 MINUTE GROUP BY window_start ORDER BY window_start", "minute", ["desktop", "mobile", "tablet"], 3),
        ]),
        ("IoT sensor readings", "Hourly rollups and live anomaly monitoring.", [
            W(1, "Sensors reporting", "kpi", "SELECT count(DISTINCT sensor_id) AS sensors FROM iot_hourly", y=["sensors"]),
            W(2, "Quarantined faulty readings", "kpi", "SELECT count(*) AS rejected FROM quarantine_iot_hourly_quarantine", y=["rejected"]),
            W(3, "Avg temperature by site (hourly)", "line", "SELECT strftime(hour, '%m-%d %H:00') AS hour, round(avg(avg_temp_c) FILTER (WHERE site='plant-a'),2) AS plant_a, round(avg(avg_temp_c) FILTER (WHERE site='plant-b'),2) AS plant_b, round(avg(avg_temp_c) FILTER (WHERE site='warehouse'),2) AS warehouse FROM iot_hourly GROUP BY hour ORDER BY hour", "hour", ["plant_a", "plant_b", "warehouse"], 3),
            W(4, "LIVE avg temp per sensor (last 5 min)", "bar", "SELECT group_key AS sensor, round(avg(avg_temp_c),2) AS avg_temp_c, sum(anomalies) AS anomalies FROM stream_iot_by_sensor WHERE window_start > now()::TIMESTAMP - INTERVAL 5 MINUTE GROUP BY 1 ORDER BY 1", "sensor", ["avg_temp_c", "anomalies"], 2),
            W(5, "Low battery sensors", "table", "SELECT sensor_id, site, min(min_battery_pct) AS min_battery FROM iot_hourly GROUP BY 1,2 ORDER BY 3 LIMIT 8"),
        ]),
        ("Pipeline performance", "Run history, durations and data quality from the platform's own metadata.", [
            W(1, "Runs (all time)", "kpi", "SELECT count(*) AS runs FROM _pipeline_runs", y=["runs"]),
            W(2, "Success rate %", "kpi", "SELECT round(100.0 * avg(CASE WHEN status='success' THEN 1 ELSE 0 END), 1) AS success FROM _pipeline_runs WHERE status IN ('success','failed')", y=["success"]),
            W(3, "Avg quality score", "kpi", "SELECT round(avg(score), 1) AS score FROM _quality_reports", y=["score"]),
            W(4, "Avg duration by pipeline (s)", "bar", "SELECT pipeline, round(avg(duration_s),2) AS avg_s FROM _pipeline_runs WHERE status='success' GROUP BY 1", "pipeline", ["avg_s"]),
            W(5, "Records written vs quarantined", "bar", "SELECT pipeline, sum(records_written) AS written, sum(records_quarantined) AS quarantined FROM _pipeline_runs GROUP BY 1", "pipeline", ["written", "quarantined"], 2),
            W(6, "Quality score trend", "line", "SELECT strftime(created_at, '%m-%d %H:%M') AS t, pipeline, score FROM _quality_reports ORDER BY created_at", "t", ["score"], 3),
        ]),
    ]
    for name, desc, widgets in dashboards:
        d = Dashboard(workspace_id=ws.id, name=name, description=desc, widgets=widgets, is_demo=True, created_by=admin.id)
        db.add(d)
        db.flush()
        from .analytics import referenced_tables, table_names

        names = table_names(db, ws.id)
        for w in widgets:
            for t in referenced_tables(w["sql"]):
                if t in names:
                    catalog.add_edge(db, ws.id, f"dataset:{names[t].id}", f"dashboard:{d.id}", "query")
    for name, sql in [("Revenue by region and channel", "SELECT region, channel, round(sum(revenue),2) AS revenue, count(*) AS orders FROM sales_orders GROUP BY 1,2 ORDER BY revenue DESC"),
                      ("Converted sessions by device", "SELECT device, count(*) FILTER (WHERE converted) AS converted, count(*) AS sessions FROM web_sessions GROUP BY 1"),
                      ("Hottest sensor-hours", "SELECT sensor_id, site, hour, max_temp_c FROM iot_hourly ORDER BY max_temp_c DESC LIMIT 20")]:
        db.add(SavedQuery(workspace_id=ws.id, name=name, sql=sql, created_by=admin.id))
    db.commit()


def _wait_for_api(timeout=60):
    url = os.getenv("DEMO_FEED_URL", "http://127.0.0.1:8000/api/demo/feeds/orders").split("/api/")[0] + "/api/health"
    for _ in range(timeout):
        try:
            if httpx.get(url, timeout=2).status_code == 200:
                return True
        except Exception:
            pass
        time.sleep(1)
    return False


def run_seed(db: Session, run_pipelines: bool = True, start_streams: bool = True):
    ws, admin = seed_core(db)
    src = seed_sources(db, ws, admin)
    for key in ("products", "customers"):
        if not src[key].last_success_at:
            ingest(db, src[key])
    pipes = seed_pipelines(db, ws, admin, src)
    if start_streams and os.getenv("DEMO_STREAMS_AUTOSTART", "true").lower() == "true":
        for kind, rate in (("sales", 4), ("web", 8), ("iot", 6)):
            producer.start(kind, rate)
        for p in pipes:
            if p.mode == "streaming" and p.active:
                streams.start(p.id)
    if run_pipelines:
        from ..models import PipelineRun

        _wait_for_api()
        for p in pipes:
            if p.mode == "batch" and not db.scalar(select(PipelineRun).where(PipelineRun.pipeline_id == p.id)):
                trigger(db, p, "seed", background=False)
    seed_dashboards(db, ws, admin)
    log.info("seed complete")

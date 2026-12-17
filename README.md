# DataPulse — Real-Time Data Engineering, Streaming ETL & Analytics

DataPulse connects data sources, ingests and validates data, runs batch pipelines (Airflow) and streaming pipelines (Kafka → Spark Structured Streaming), stores versioned Parquet datasets in a MinIO data lake, queries them with DuckDB and shows live dashboards, lineage and data quality.

> **Demo data is synthetic.** The seeded sources (product catalogue, customers, an orders REST feed, clickstream, IoT sensors and a small CRM database) are generated. They are labelled `demo`/`synthetic` in the UI. Every dashboard number comes from data that the local pipelines actually processed; none is hard-coded. **No external service needs credentials.**

## Live demo

| | |
|---|---|
| App | https://datapulse-mandeep.netlify.app |
| API | https://datapulse-api-lbvb.onrender.com (docs at `/docs`) |
| Demo login | admin@datapulse.local / Admin@12345 |

Hosted on free tiers (Netlify + Render + Neon). The API sleeps when idle, so the first request after a break can take about a minute.

## Features

| Area | Included |
|---|---|
| Sources | CSV / JSON / NDJSON upload, REST API (pagination, auth headers), PostgreSQL (read-only), Kafka topic, synthetic generators. Name, description, type, config, schema, field mapping, schedule, last success, status. Credentials encrypted and never returned. |
| Ingestion | Schema inference, field mapping, type validation, duplicate detection, quarantine of failed records, retry with backoff, idempotent re-ingestion (unchanged data → no new version), preview before activation |
| Streaming | Kafka producers and consumers, event-time windows, watermarks / late data, stateful dedupe, checkpointing, dead-letter topics, throughput and lag. Three example pipelines: real-time sales, website activity, IoT sensors |
| Batch ETL | Airflow DAG per pipeline (generated from templates), schedules, manual runs, per-task retries, task dependencies, run history, failure alerts, stage logs and durations, plus a maintenance DAG |
| Transformations | select, rename, filter, cast, fill/drop nulls, dedupe, join, group-by, safe derived columns, date/time parts and truncation, sort, limit. Preview before saving, versioned definitions |
| Data quality | not_null, unique, type, range, allowed values, regex, schema, referential integrity, distribution drift, row count. Score, failed samples, trend, per-pipeline reports, stop or quarantine |
| Lake & warehouse | MinIO + Parquet, raw / cleaned / curated / quarantine zones, versions, schema, partitions, retention, lineage, preview, CSV/Parquet download |
| Analytics | DuckDB SQL workspace (read-only, timeout, row limit), history, saved queries, charts, CSV export, dashboard builder, four demo dashboards |
| Observability | Lineage graph, pipeline runs, records read/written, errors, freshness, consumer lag, Spark job status, Airflow task status, service health, Prometheus metrics, Grafana dashboard |
| Security | JWT + refresh rotation, workspace RBAC (owner, engineer, analyst, viewer), workspace isolation, encrypted credentials, upload limits, rate limits, SQL restrictions, audit log, secrets from env |

Architecture and data-flow diagrams: [docs/architecture.md](docs/architecture.md).

## Mac setup (Apple Silicon or Intel)

### 1. Prerequisites

1. Install **Docker Desktop for Mac**: https://www.docker.com/products/docker-desktop/
2. Docker Desktop → **Settings → Resources**: give it at least **8 GB memory** and 4 CPUs (Kafka, Spark, Airflow and MinIO run together). Apply & restart.

### 2. Configure

```bash
cd datapulse
cp .env.example .env
python3 -c "import secrets; print('JWT_SECRET=' + secrets.token_urlsafe(48)); print('SERVICE_TOKEN=' + secrets.token_urlsafe(32))"
# paste both lines into .env (replace the placeholders)
```

### 3. Start

```bash
docker compose up -d --build
docker compose logs -f api        # wait for "seed complete" (about 1 minute)
```

The first build downloads the Spark connector JARs and Airflow image; allow 5–10 minutes. The Spark job starts once the API is healthy.

**Lower-memory Macs (8 GB total):** set `STREAM_ENGINE=python` in `.env`, then `docker compose up -d --build --scale spark-streaming=0`. Streams are then processed by the built-in engine with the same semantics.

### 4. Open

| Service | URL | Login |
|---|---|---|
| DataPulse app | http://localhost:5173 | demo accounts below |
| API docs | http://localhost:8000/api/docs | — |
| Airflow | http://localhost:8080 | admin / admin |
| MinIO console (lake) | http://localhost:9001 | datapulse / datapulse-secret |
| Kafka UI | http://localhost:8082 | — |
| Spark UI | http://localhost:4040 | — |
| Grafana | http://localhost:3001 | admin / admin |
| Prometheus | http://localhost:9090 | — |

### Demo accounts (seeded, local only)

| Role | Email | Password |
|---|---|---|
| Owner (Demo + Finance workspaces) | admin@datapulse.local | Admin@12345 |
| Engineer | engineer@datapulse.local | Engineer@12345 |
| Analyst | analyst@datapulse.local | Analyst@12345 |
| Viewer | viewer@datapulse.local | Viewer@12345 |
| Owner of the isolated Finance workspace | finance@datapulse.local | Finance@12345 |

## The full journey in 10 minutes

1. **Connect a source.** Sign in as *engineer* → Data sources → New source → upload `sample_data/orders_sample.csv`. Click **Preview**: inferred schema, valid / invalid / duplicate counts and sample rows. Adjust the mapping or types, then **Activate & ingest**. The data lands in `raw.<name>`.
2. **Transform.** Transformations → *Sales enrichment* → **Preview** on `raw.orders_rest_feed` to see per-step row counts, then edit a step and save it as a new version.
3. **Run a batch pipeline.** Pipelines → *Daily sales ETL* → **Run now**. With Airflow the run shows up as DAG `dp_ws1_daily_sales_etl`; Execution history shows each stage, records, quarantine and the quality report.
4. **Streaming.** Ingestion monitor: the sales, web and IoT producers publish to Kafka; Spark (or the built-in engine) writes windowed aggregates. Watch events/sec, lag, late / duplicate / dead-letter counts and checkpoints.
5. **Quality.** Data quality shows scores, failing rules and failed-record samples. *IoT sensor quality* quarantines out-of-range readings; create a copy with `failure_action: stop` to see a failed run and an alert.
6. **Query.** Sign in as *analyst* → SQL workspace: `SELECT * FROM sales_orders LIMIT 10`, chart it, save it, export CSV. Try `DROP TABLE sales_orders` or `read_csv('/etc/passwd')` to see them rejected.
7. **Dashboards.** Sales & revenue, User engagement, IoT sensor readings and Pipeline performance refresh every 10 seconds; their "LIVE" widgets read the streaming aggregates. Edit a dashboard to add a widget.
8. **Lineage and monitoring.** Lineage traces source → dataset → pipeline/transformation → dataset → dashboard; click a node to focus it. System monitoring shows Postgres, MinIO, Redis, Kafka, Airflow and the stream engine. Grafana has the provisioned "DataPulse — Pipelines & streaming" dashboard.
9. **Isolation.** Sign in as *finance@…*: you see only `budget_lines`. As *analyst*, `SELECT * FROM budget_lines` fails.

## Running without Docker (development)

Uses SQLite, a local folder as the lake, in-memory event queues and the built-in stream engine; no Kafka, Spark, Airflow or MinIO needed.

```bash
cd backend
python3.12 -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt
uvicorn app.main:app --reload --port 8000

cd ../frontend && npm install && npm run dev   # http://localhost:5173
```

## Tests

```bash
cd backend && source .venv/bin/activate && pytest       # 57 tests + 1 Spark test (runs where pyspark + Java exist)
cd frontend && npm test
# Spark aggregation tests run inside the Spark container (needs Java + pyspark):
docker compose exec spark-streaming python -m pytest -q /opt/datapulse/tests
```

Covered: file ingestion, schema inference, type validation, transformations (every step type, expression sandbox), duplicate handling, idempotent ingestion, quality rules, stop vs quarantine, Kafka/stream processing semantics (windows, watermark, late data, dedupe, dead letters, checkpoint restore, state eviction), Spark aggregations (when pyspark is available), Airflow-style stage execution with task retry, local retries, Parquet partitioned storage and retention, DuckDB analytics, SQL safety, timeouts and row limits, dataset permissions by role, workspace isolation, REST API failures with retries, pagination, pipeline recovery and lineage.

The backend tests run against SQLite and the local lake. Against the Docker stack, the same flows can be exercised through the UI or API.

## Configuration reference (`.env`)

| Variable | Purpose |
|---|---|
| `JWT_SECRET`, `SERVICE_TOKEN` | Token signing; Airflow → API authentication |
| `FERNET_KEY` | Encryption key for source credentials (derived from JWT_SECRET if empty; set it in shared environments) |
| `STREAM_ENGINE` | `spark` (default) or `python` |
| `ALERT_WEBHOOK_URL` | Optional Slack-style webhook for pipeline failure alerts |
| `POSTGRES_*`, `MINIO_ROOT_*`, `AIRFLOW_*`, `GRAFANA_*`, `CRM_READER_PASSWORD` | Service credentials |

## External services and credentials

Nothing in the default setup calls an external service or needs a paid key. The "Orders REST feed" is a built-in endpoint (`/api/demo/feeds/orders`) that serves synthetic orders. To pull from a real REST API, create a REST source and put its token under **Credentials**; it is encrypted and never shown again.

## Project layout

```
datapulse/
├── backend/app/
│   ├── api/            auth, sources, pipelines (+transformations, generators), data (datasets, quality, analytics, dashboards, lineage, demo feed), monitoring (+internal Airflow API)
│   ├── connectors/     CSV/JSON, REST, PostgreSQL, Kafka, synthetic
│   ├── services/       ingestion, schema, transforms, quality, pipelines, streaming, analytics (DuckDB), sqlguard, catalog, airflow, seed
│   ├── lake.py         MinIO / local Parquet storage
│   └── security.py     JWT, workspace RBAC, Fernet, audit
├── spark/jobs/streaming_job.py
├── airflow/dags/       datapulse_factory.py (one DAG per pipeline), datapulse_maintenance.py
├── frontend/           React + TS + Vite + Tailwind + Recharts + React Flow
├── infra/              Postgres init (Airflow DB, read-only CRM), Prometheus, Grafana
├── sample_data/        synthetic CSV / JSON / NDJSON files
└── docker-compose.yml
```

## Troubleshooting (Mac)

* **Containers exit with code 137**: increase Docker Desktop memory, or use `STREAM_ENGINE=python` with `--scale spark-streaming=0`.
* **No Airflow DAGs**: the factory needs the API up; wait ~30 s after the API is healthy, then refresh the Airflow UI.
* **Spark job restarts**: check `docker compose logs spark-streaming`; it waits for pipelines and Kafka topics.
* **Port conflicts**: Postgres is published on 5433 to avoid clashing with a local Postgres; change any left-hand port in `docker-compose.yml`.
* **Start fresh**: `docker compose down -v`.

## Licence

MIT.

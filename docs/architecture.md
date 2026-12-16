# DataPulse architecture

## Data flow

```mermaid
flowchart LR
  subgraph Sources
    CSV[CSV / JSON upload]
    REST[REST API]
    PG[(PostgreSQL<br/>read-only)]
    GEN[Synthetic generators]
    KT[Kafka topic]
  end
  CSV & REST & PG & KT --> ING[Ingestion engine<br/>mapping · type validation · dedupe · quarantine]
  ING --> RAW[(MinIO lake<br/>raw zone · Parquet)]
  GEN -->|sales/web/iot events| K[(Kafka<br/>sales.events · web.events · iot.events)]
  K --> SP[Spark Structured Streaming<br/>watermark · dedupe · windows · checkpoints]
  SP -->|malformed| DLQ[(*.dlq topics)]
  SP --> RAWS[(lake raw/stream_* Parquet)]
  SP --> AGG[(Postgres<br/>stream_aggregates)]
  RAW --> AF{{Airflow DAG<br/>per pipeline}}
  AF -->|stage tasks call API| ETL[Batch engine<br/>extract → validate → transform → load → quality → refresh]
  ETL --> CUR[(lake curated zone<br/>versioned, partitioned Parquet)]
  ETL --> Q[(lake quarantine zone)]
  ETL --> META[(Postgres metadata<br/>runs · versions · quality · lineage)]
  CUR & AGG & META --> DDB[DuckDB<br/>read-only, per-workspace]
  DDB --> API[FastAPI]
  API --> UI[React dashboards<br/>SQL workspace · lineage]
  API -->|/metrics| PROM[Prometheus] --> GRAF[Grafana]
```

## Batch run (Airflow orchestrated)

```mermaid
sequenceDiagram
  participant AF as Airflow scheduler
  participant API as DataPulse API
  participant L as MinIO lake
  participant DB as Postgres
  AF->>API: POST /internal/pipelines/{id}/runs
  API->>DB: create run (queued)
  loop each stage task (retries per task)
    AF->>API: POST /internal/runs/{run}/stages/{stage}
    API->>L: read previous stage from _staging/run{run}/
    API->>L: write stage output
    API->>DB: stage log, counts
  end
  Note over API: load writes curated vN; failing rows -> quarantine (or stop)
  API->>DB: quality report, lineage, run=success
  AF-->>API: on final failure: POST /internal/runs/{run}/fail -> notification + webhook
```

Without Airflow (`AIRFLOW_URL` empty) the same stages run in-process with whole-run retries, and a built-in cron scheduler triggers scheduled pipelines.

## Streaming semantics

| Concern | Spark job | Built-in Python engine |
|---|---|---|
| Event time | `event_time` parsed to timestamp | same |
| Windows | tumbling `window(event_ts, N s)` | same |
| Late data | `withWatermark` (drops events behind watermark) | events behind watermark counted as late and dropped |
| Dedupe | `dropDuplicates(event_id, event_ts)` within watermark | stateful `event_id` set, evicted behind watermark |
| Dead letters | invalid rows → `<topic>.dlq` | counted, sent to `<topic>.dlq` when Kafka is on |
| Checkpointing | `s3a://datapulse/_checkpoints/pipeline{id}/...` | offsets + window state + seen IDs in `stream_status.checkpoint` |
| Output | upsert into `stream_aggregates`; raw archive Parquet | upsert into `stream_aggregates` |

## Lake layout

```
datapulse/                       (MinIO bucket)
  ws{workspace}/raw/{dataset}/v{n}/part-0000.parquet
  ws{workspace}/curated/{dataset}/v{n}/{partition_col}={value}/part-0000.parquet
  ws{workspace}/quarantine/{dataset}/v{n}/...
  ws{workspace}/_staging/run{id}/{stage}/...      (deleted after the run)
  ws{workspace}/_uploads/...                      (uploaded source files)
  _checkpoints/pipeline{id}/...                   (Spark)
```

## Security model

* JWT access tokens + rotating refresh tokens; bcrypt passwords.
* Workspace roles: owner > engineer > analyst > viewer. Every query is filtered by the workspace from the `X-Workspace-Id` header after a membership check.
* Source credentials: Fernet-encrypted in `sources.secret_config`, write-only through the API, redacted from audit logs.
* PostgreSQL sources: identifier validation or SELECT-only parsing, `default_transaction_read_only=on`, `statement_timeout`, and a read-only database role in the demo.
* SQL workspace: sqlglot allows one SELECT; file/system functions are blocked; DuckDB runs in memory with only the workspace's datasets registered, `enable_external_access=false`, `lock_configuration=true`, a timeout and a row limit.
* Transformations: JSON step definitions; derived columns use a whitelisted AST interpreter (no `eval`).
* Uploads: extension allow-list, UTF-8 check, size limit. API rate limits (Redis or in-memory). Audit log for every change.

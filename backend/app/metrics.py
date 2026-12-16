from prometheus_client import Counter, Gauge, Histogram

INGESTED_RECORDS = Counter("datapulse_ingested_records_total", "Records written to the raw zone", ["source_type"])
PIPELINE_RUNS = Counter("datapulse_pipeline_runs_total", "Pipeline runs finished", ["mode", "status"])
PIPELINE_DURATION = Histogram("datapulse_pipeline_duration_seconds", "Batch pipeline run duration", buckets=(0.5, 1, 2, 5, 10, 30, 60, 120, 300))
RECORDS_PROCESSED = Counter("datapulse_records_processed_total", "Records read by pipelines", ["pipeline"])
QUALITY_SCORE = Gauge("datapulse_quality_score", "Latest quality score per pipeline", ["pipeline"])
STREAM_EVENTS = Counter("datapulse_stream_events_total", "Streaming events by outcome", ["pipeline", "outcome"])
STREAM_LAG = Gauge("datapulse_stream_consumer_lag", "Kafka consumer lag per streaming pipeline", ["pipeline"])
QUERIES = Counter("datapulse_queries_total", "Analytics queries", ["status"])
QUERY_LATENCY = Histogram("datapulse_query_seconds", "Analytics query latency", buckets=(0.01, 0.05, 0.1, 0.25, 0.5, 1, 2, 5, 15))
DATA_FRESHNESS = Gauge("datapulse_dataset_age_seconds", "Seconds since dataset was last updated", ["dataset"])

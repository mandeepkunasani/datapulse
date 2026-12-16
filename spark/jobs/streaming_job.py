"""DataPulse Spark Structured Streaming job.

For each active streaming pipeline (read from Postgres at startup) this job:
  * reads JSON events from its Kafka topic
  * parses with an explicit schema; unparseable / incomplete events -> `<topic>.dlq` Kafka topic
  * uses event time with a watermark (late events beyond it are dropped by Spark's state handling)
  * deduplicates on event_id within the watermark (stateful dropDuplicates)
  * computes tumbling-window aggregates grouped by the pipeline's key
  * archives valid raw events as Parquet into the MinIO lake (raw zone, partitioned by date)
  * upserts window results into Postgres `stream_aggregates` (live dashboards) via foreachBatch
  * checkpoints every query in MinIO (s3a://<bucket>/_checkpoints/...) for exactly-once file output and restart recovery
  * reports progress (rates, watermark) into `stream_status`

Run (inside the spark container):
  spark-submit /opt/datapulse/jobs/streaming_job.py
"""
import json
import os
import time
from datetime import datetime

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, IntegerType, StringType, StructField, StructType

SCHEMAS = {
    "sales": StructType([StructField(c, t) for c, t in [("event_id", StringType()), ("event_time", StringType()), ("order_id", StringType()), ("customer_id", StringType()),
                                                         ("product_id", StringType()), ("category", StringType()), ("quantity", StringType()), ("unit_price", StringType()),
                                                         ("region", StringType()), ("channel", StringType())]]),
    "web": StructType([StructField(c, StringType()) for c in ["event_id", "event_time", "session_id", "user_id", "page", "event_type", "device", "duration_ms"]]),
    "iot": StructType([StructField(c, StringType()) for c in ["event_id", "event_time", "sensor_id", "site", "temperature_c", "humidity_pct", "battery_pct"]]),
}
GROUP = {"sales": "category", "web": "device", "iot": "sensor_id"}
REQUIRED = {"sales": ["event_id", "event_time", "category", "quantity", "unit_price"], "web": ["event_id", "event_time", "session_id", "event_type", "device"],
            "iot": ["event_id", "event_time", "sensor_id", "temperature_c"]}


def typed(df: DataFrame, kind: str) -> DataFrame:
    df = df.withColumn("event_ts", F.to_timestamp("event_time"))
    if kind == "sales":
        return df.withColumn("quantity", F.col("quantity").cast(IntegerType())).withColumn("unit_price", F.col("unit_price").cast(DoubleType()))
    if kind == "web":
        return df.withColumn("duration_ms", F.col("duration_ms").cast(DoubleType()))
    return df.withColumn("temperature_c", F.col("temperature_c").cast(DoubleType())).withColumn("humidity_pct", F.col("humidity_pct").cast(DoubleType()))


def valid_condition(kind: str):
    cond = F.col("event_ts").isNotNull()
    for c in REQUIRED[kind]:
        if c != "event_time":
            cond = cond & F.col(c).isNotNull()
    return cond


def metric_exprs(kind: str):
    if kind == "sales":
        rev = F.col("quantity") * F.col("unit_price")
        return [F.count("*").alias("events"), F.countDistinct("order_id").alias("orders"), F.round(F.sum(rev), 2).alias("revenue"), F.sum("quantity").alias("units")]
    if kind == "web":
        return [F.count("*").alias("events"), F.approx_count_distinct("session_id").alias("sessions"),
                F.sum(F.when(F.col("event_type") == "purchase", 1).otherwise(0)).alias("purchases"), F.round(F.avg("duration_ms"), 1).alias("avg_duration_ms")]
    return [F.count("*").alias("readings"), F.round(F.avg("temperature_c"), 2).alias("avg_temp_c"), F.round(F.max("temperature_c"), 2).alias("max_temp_c"),
            F.round(F.min("temperature_c"), 2).alias("min_temp_c"), F.round(F.avg("humidity_pct"), 1).alias("avg_humidity_pct"),
            F.sum(F.when((F.col("temperature_c") < -20) | (F.col("temperature_c") > 60), 1).otherwise(0)).alias("anomalies")]


def aggregate_batch(df: DataFrame, kind: str, window_s: int) -> DataFrame:
    """Same aggregation as the stream, for a static DataFrame (used by tests)."""
    t = typed(df, kind).where(valid_condition(kind)).dropDuplicates(["event_id"])
    return (t.groupBy(F.window("event_ts", f"{window_s} seconds").alias("w"), F.col(GROUP[kind]).alias("group_key")).agg(*metric_exprs(kind))
             .select(F.col("w.start").alias("window_start"), F.col("w.end").alias("window_end"), "group_key", *[e for e in metric_names(kind)]).orderBy("window_start"))


def metric_names(kind):
    return {"sales": ["events", "orders", "revenue", "units"], "web": ["events", "sessions", "purchases", "avg_duration_ms"],
            "iot": ["readings", "avg_temp_c", "max_temp_c", "min_temp_c", "avg_humidity_pct", "anomalies"]}[kind]


# ---------------- runtime (Kafka + Postgres + MinIO) ----------------

def pg():
    import psycopg2

    return psycopg2.connect(host=os.environ["PGHOST"], port=os.environ.get("PGPORT", "5432"), dbname=os.environ["PGDATABASE"], user=os.environ["PGUSER"], password=os.environ["PGPASSWORD"])


def load_pipelines():
    for _ in range(60):
        try:
            with pg() as c, c.cursor() as cur:
                cur.execute("SELECT id, workspace_id, name, stream_config FROM pipelines WHERE mode='streaming' AND active")
                rows = cur.fetchall()
                if rows:
                    return [{"id": r[0], "ws": r[1], "name": r[2], "cfg": r[3] if isinstance(r[3], dict) else json.loads(r[3])} for r in rows]
        except Exception as e:
            print("waiting for pipelines:", e)
        time.sleep(5)
    return []


def upsert_batch(pipe: dict, kind: str):
    names = metric_names(kind)

    def fn(batch_df: DataFrame, batch_id: int):
        rows = batch_df.collect()
        if not rows:
            return
        with pg() as c, c.cursor() as cur:
            for r in rows:
                metrics = {n: (float(r[n]) if r[n] is not None else None) for n in names}
                cur.execute("""INSERT INTO stream_aggregates (workspace_id, pipeline_id, window_start, window_end, group_key, metrics, updated_at)
                               VALUES (%s,%s,%s,%s,%s,%s,now()) ON CONFLICT (pipeline_id, window_start, group_key)
                               DO UPDATE SET metrics = EXCLUDED.metrics, updated_at = now()""",
                            (pipe["ws"], pipe["id"], r["window_start"], r["window_end"], str(r["group_key"]), json.dumps(metrics)))
    return fn


def report_progress(queries: dict):
    with pg() as c, c.cursor() as cur:
        for pid, (q, dlq_q) in queries.items():
            p = q.lastProgress or {}
            wm = (p.get("eventTime") or {}).get("watermark")
            status = "running" if q.isActive else "failed"
            err = str(q.exception())[:500] if not q.isActive and q.exception() else None
            cur.execute("""INSERT INTO stream_status (pipeline_id, engine, status, events_total, events_per_sec, late_events, duplicates, dead_letters, watermark, checkpoint, last_batch_at, error)
                           VALUES (%s,'spark',%s,%s,%s,0,0,0,%s,%s,now(),%s)
                           ON CONFLICT (pipeline_id) DO UPDATE SET engine='spark', status=EXCLUDED.status,
                             events_total = stream_status.events_total + %s, events_per_sec=EXCLUDED.events_per_sec, watermark=EXCLUDED.watermark,
                             checkpoint=EXCLUDED.checkpoint, last_batch_at=now(), error=EXCLUDED.error""",
                        (pid, status, int(p.get("numInputRows", 0)), float(p.get("processedRowsPerSecond") or 0.0),
                         datetime.fromisoformat(wm.replace("Z", "")) if wm else None, json.dumps({"batch_id": p.get("batchId"), "saved_at": p.get("timestamp")}), err, int(p.get("numInputRows", 0))))


def main():
    bucket = os.environ.get("MINIO_BUCKET", "datapulse")
    spark = (SparkSession.builder.appName("datapulse-streaming")
             .config("spark.sql.shuffle.partitions", "4")
             .config("spark.hadoop.fs.s3a.endpoint", "http://" + os.environ["MINIO_ENDPOINT"])
             .config("spark.hadoop.fs.s3a.access.key", os.environ["MINIO_ACCESS_KEY"])
             .config("spark.hadoop.fs.s3a.secret.key", os.environ["MINIO_SECRET_KEY"])
             .config("spark.hadoop.fs.s3a.path.style.access", "true")
             .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
             .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
             .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    bootstrap = os.environ.get("KAFKA_BOOTSTRAP", "kafka:9092")
    queries = {}
    for pipe in load_pipelines():
        kind = pipe["cfg"]["kind"]
        topic = pipe["cfg"].get("topic", f"{kind}.events")
        win, wm = int(pipe["cfg"].get("window_seconds", 60)), int(pipe["cfg"].get("watermark_seconds", 120))
        ck = f"s3a://{bucket}/_checkpoints/pipeline{pipe['id']}"
        raw = (spark.readStream.format("kafka").option("kafka.bootstrap.servers", bootstrap).option("subscribe", topic)
               .option("startingOffsets", "latest").option("failOnDataLoss", "false").load())
        parsed = raw.select(F.col("value").cast("string").alias("json")).withColumn("e", F.from_json("json", SCHEMAS[kind])).select("json", "e.*")
        t = typed(parsed, kind)
        good, bad = t.where(valid_condition(kind)), t.where(~valid_condition(kind))
        # dead letters -> Kafka DLQ topic
        dlq = (bad.select(F.col("json").alias("value")).writeStream.format("kafka").option("kafka.bootstrap.servers", bootstrap)
               .option("topic", f"{topic}.dlq").option("checkpointLocation", f"{ck}/dlq").start())
        deduped = good.withWatermark("event_ts", f"{wm} seconds").dropDuplicates(["event_id", "event_ts"])
        # raw archive (exactly-once file sink)
        (deduped.drop("json").withColumn("event_date", F.to_date("event_ts")).writeStream.format("parquet")
         .option("path", f"s3a://{bucket}/ws{pipe['ws']}/raw/stream_{kind}_events").option("checkpointLocation", f"{ck}/archive")
         .partitionBy("event_date").trigger(processingTime="30 seconds").start())
        agg = (deduped.groupBy(F.window("event_ts", f"{win} seconds").alias("w"), F.col(GROUP[kind]).alias("group_key")).agg(*metric_exprs(kind))
               .select(F.col("w.start").alias("window_start"), F.col("w.end").alias("window_end"), "group_key", *metric_names(kind)))
        q = (agg.writeStream.outputMode("update").foreachBatch(upsert_batch(pipe, kind)).option("checkpointLocation", f"{ck}/agg")
             .trigger(processingTime="5 seconds").queryName(f"pipeline_{pipe['id']}").start())
        queries[pipe["id"]] = (q, dlq)
        print(f"started {pipe['name']} on {topic}")
    while True:
        time.sleep(10)
        try:
            report_progress(queries)
        except Exception as e:
            print("progress report failed:", e)


if __name__ == "__main__":
    main()

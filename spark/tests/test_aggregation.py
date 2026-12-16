"""Run inside the spark container:  docker compose exec spark-streaming python -m pytest -q /opt/datapulse/tests"""
import sys

sys.path.insert(0, "/opt/datapulse/jobs")

from pyspark.sql import SparkSession  # noqa: E402

import streaming_job as sj  # noqa: E402


def _spark():
    return SparkSession.builder.master("local[1]").appName("datapulse-test").getOrCreate()


def test_sales_window_aggregation_dedupes_and_sums():
    spark = _spark()
    rows = [(f"e{i}", f"2026-01-01T12:00:{i:02d}", "apparel", "2", "5.0", f"o{i}") for i in range(3)] + [("e0", "2026-01-01T12:00:00", "apparel", "2", "5.0", "o0")]
    df = spark.createDataFrame(rows, ["event_id", "event_time", "category", "quantity", "unit_price", "order_id"])
    out = sj.aggregate_batch(df, "sales", 60).collect()
    assert len(out) == 1 and out[0]["revenue"] == 30.0 and out[0]["events"] == 3 and out[0]["units"] == 6


def test_invalid_rows_excluded_and_iot_anomalies_counted():
    spark = _spark()
    rows = [("a", "2026-01-01T00:00:01", "s1", "plant-a", "21.5", "40", "90"), ("b", "2026-01-01T00:00:02", "s1", "plant-a", "150", "40", "90"),
            ("c", "not-a-time", "s1", "plant-a", "20", "40", "90"), ("d", "2026-01-01T00:00:03", "s1", "plant-a", None, "40", "90")]
    df = spark.createDataFrame(rows, ["event_id", "event_time", "sensor_id", "site", "temperature_c", "humidity_pct", "battery_pct"])
    out = sj.aggregate_batch(df, "iot", 30).collect()
    assert out[0]["readings"] == 2 and out[0]["anomalies"] == 1 and out[0]["max_temp_c"] == 150.0

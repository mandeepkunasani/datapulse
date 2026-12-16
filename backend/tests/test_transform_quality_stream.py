import json
from datetime import datetime, timedelta

import pandas as pd
import pytest

from app.services.quality import run_checks
from app.services.streaming import StreamProcessor
from app.services.transforms import TransformError, eval_expression, run_steps

DF = pd.DataFrame({
    "id": [1, 2, 2, 3, 4], "cat": ["a", "b", "b", "a", None], "qty": [1, 2, 2, None, 5], "price": [10.0, 20.0, 20.0, 5.0, 1.0],
    "ts": ["2026-01-01T10:15:00", "2026-01-01T11:20:00", "2026-01-01T11:20:00", "2026-01-02T00:05:00", "2026-01-03T23:59:00"],
})


def test_core_steps():
    out = run_steps(DF, [
        {"type": "dedupe", "keys": ["id"]},
        {"type": "fill_null", "column": "qty", "strategy": "constant", "value": 0},
        {"type": "fill_null", "column": "cat", "strategy": "mode"},
        {"type": "derive", "name": "revenue", "expression": "qty * price"},
        {"type": "filter", "conditions": [{"column": "revenue", "op": "gt", "value": 0}]},
        {"type": "rename", "mapping": {"cat": "category"}},
        {"type": "select", "columns": ["id", "category", "revenue"]},
        {"type": "sort", "by": ["revenue"], "ascending": False},
    ])
    assert out.to_dict("records") == [{"id": 2, "category": "b", "revenue": 40.0}, {"id": 1, "category": "a", "revenue": 10.0}, {"id": 4, "category": "a", "revenue": 5.0}]


def test_cast_datetime_and_groupby():
    out = run_steps(DF, [
        {"type": "cast", "column": "ts", "to": "timestamp"},
        {"type": "datetime", "column": "ts", "parts": ["date", "hour", "weekday"], "prefix": "t"},
        {"type": "datetime", "column": "ts", "truncate": "day", "output": "day"},
        {"type": "group_by", "keys": ["day"], "aggregations": [{"column": "price", "func": "sum", "alias": "total"}, {"column": "id", "func": "nunique", "alias": "ids"}]},
    ])
    assert out["total"].tolist() == [50.0, 5.0, 1.0] and out["ids"].tolist() == [2, 1, 1]


def test_join_with_loader():
    right = pd.DataFrame({"cat": ["a", "b"], "label": ["Alpha", "Beta"]})
    out = run_steps(DF, [{"type": "join", "dataset": "cats", "left_on": "cat", "right_on": "cat", "how": "inner", "columns": ["label"]}], load_dataset=lambda n: right)
    assert set(out["label"]) == {"Alpha", "Beta"} and len(out) == 4


def test_filter_ops():
    out = run_steps(DF, [{"type": "filter", "logic": "or", "conditions": [{"column": "cat", "op": "is_null"}, {"column": "id", "op": "in", "value": [1]}]}])
    assert sorted(out["id"]) == [1, 4]


@pytest.mark.parametrize("expr", ["__import__('os').system('id')", "price.__class__", "(lambda: 1)()", "open('/etc/passwd')", "[x for x in price]", "price[0]", "2 ** 1000", "eval('1')"])
def test_expression_sandbox_rejects_code(expr):
    with pytest.raises(TransformError):
        eval_expression(expr, DF)


def test_expression_functions():
    s = eval_expression("if_else(price > 10, upper(coalesce(cat, 'none')), 'cheap')", DF)
    assert s.tolist() == ["cheap", "B", "B", "cheap", "cheap"]
    assert eval_expression("round(price / 3, 2)", DF).iloc[0] == 3.33


def test_unknown_column_gives_clear_error():
    with pytest.raises(TransformError, match="Step 1"):
        run_steps(DF, [{"type": "select", "columns": ["nope"]}])


def test_quality_rules_and_score():
    res = run_checks(DF, [
        {"type": "not_null", "column": "cat"}, {"type": "unique", "column": "id"}, {"type": "range", "column": "price", "params": {"min": 2}},
        {"type": "allowed_values", "column": "cat", "params": {"values": ["a", "b"]}}, {"type": "regex", "column": "ts", "params": {"pattern": r"\d{4}-.*"}},
        {"type": "schema", "params": {"columns": ["id", "cat", "missing_col"]}}, {"type": "row_count", "params": {"min": 3}},
        {"type": "type", "column": "qty", "params": {"type": "integer"}},
    ])
    by = {r["type"]: r for r in res.results}
    assert by["not_null"]["failed_count"] == 1 and by["unique"]["failed_count"] == 1 and by["range"]["failed_count"] == 1
    assert by["allowed_values"]["passed"] and by["regex"]["passed"] and not by["schema"]["passed"] and by["row_count"]["passed"]
    assert by["not_null"]["samples"][0]["id"] == 4
    assert 0 < res.score < 100 and res.failed_rows == 2  # rows 2 (dup id) and 4 (null cat, low price)


def test_referential_and_distribution():
    ref = pd.DataFrame({"cat": ["a"]})
    res = run_checks(DF, [{"type": "referential", "column": "cat", "params": {"dataset": "cats"}}], load_dataset=lambda n: ref)
    assert res.results[0]["failed_count"] == 2  # two 'b' rows, null ignored
    base = pd.DataFrame({"price": [100.0, 110.0]})
    d = run_checks(DF, [{"type": "distribution", "column": "price", "params": {"max_mean_shift_pct": 20}}], baseline=base)
    assert not d.results[0]["passed"] and "shift" in d.results[0]["message"]


# ---------------- streaming semantics (same as the Spark job) ----------------
def ev(eid, ts, cat="apparel", qty=1, price=10.0):
    return json.dumps({"event_id": eid, "event_time": ts.isoformat(), "category": cat, "quantity": qty, "unit_price": price, "order_id": f"o-{eid}"})


def test_windowed_aggregation_dedupe_late_and_dead_letter():
    p = StreamProcessor("sales", window_s=60, watermark_s=60)
    t0 = datetime(2026, 1, 1, 12, 0, 5)
    assert p.process(ev("1", t0, qty=2, price=5)) == "processed"
    assert p.process(ev("2", t0 + timedelta(seconds=20), cat="home")) == "processed"
    assert p.process(ev("1", t0)) == "duplicate"
    assert p.process(b'{"event_id": broken') == "dead_letter"
    assert p.process(json.dumps({"event_id": "x", "event_time": t0.isoformat()})) == "dead_letter"
    assert p.process(ev("3", t0 + timedelta(minutes=5))) == "processed"  # advances watermark to 12:04:05
    assert p.process(ev("4", t0 + timedelta(seconds=30))) == "late"  # 12:00:35 < watermark
    ups = {(u["window_start"].minute, u["group_key"]): u for u in p.take_updates()}
    assert ups[(0, "apparel")]["metrics"]["revenue"] == 10.0 and ups[(0, "apparel")]["metrics"]["units"] == 2
    assert ups[(0, "apparel")]["final"] is True and ups[(5, "apparel")]["final"] is False
    assert dict(p.stats) == {"processed": 3, "duplicate": 1, "dead_letter": 2, "late": 1}


def test_checkpoint_restore_preserves_state():
    p = StreamProcessor("iot", window_s=30, watermark_s=60)
    t0 = datetime(2026, 1, 1, 8, 0, 0)
    for i, temp in enumerate([20.0, 22.0, 150.0]):
        p.process(json.dumps({"event_id": f"e{i}", "event_time": (t0 + timedelta(seconds=i)).isoformat(), "sensor_id": "s1", "temperature_c": temp, "humidity_pct": 40}))
    snap = json.loads(json.dumps(p.snapshot()))
    q = StreamProcessor("iot", window_s=30, watermark_s=60)
    q.restore(snap)
    assert q.process(json.dumps({"event_id": "e1", "event_time": t0.isoformat(), "sensor_id": "s1", "temperature_c": 1})) == "duplicate"
    q.process(json.dumps({"event_id": "e9", "event_time": (t0 + timedelta(seconds=5)).isoformat(), "sensor_id": "s1", "temperature_c": 24.0}))
    m = q.metrics(q.windows[(q.window_start(t0), "s1")])
    assert m["readings"] == 4 and m["anomalies"] == 1 and m["max_temp_c"] == 150.0


def test_state_eviction():
    p = StreamProcessor("web", window_s=60, watermark_s=60)
    t0 = datetime(2026, 1, 1, 0, 0, 0)
    for i in range(10):
        p.process(json.dumps({"event_id": str(i), "event_time": (t0 + timedelta(minutes=i)).isoformat(), "session_id": "s", "event_type": "page_view", "device": "mobile"}))
    assert p.evict() > 0 and len(p.windows) < 10


def test_spark_aggregation_matches_spec():
    """Runs the Spark job's aggregation on a local SparkSession when pyspark + Java are available (they are in the spark container)."""
    pyspark = pytest.importorskip("pyspark")
    import importlib.util
    import pathlib

    spec = importlib.util.spec_from_file_location("sj", pathlib.Path(__file__).parents[2] / "spark" / "jobs" / "streaming_job.py")
    sj = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(sj)
    from pyspark.sql import SparkSession

    spark = SparkSession.builder.master("local[1]").appName("t").getOrCreate()
    rows = [(f"e{i}", f"2026-01-01T12:00:{i:02d}", "apparel", 2, 5.0, f"o{i}") for i in range(3)] + [("e0", "2026-01-01T12:00:00", "apparel", 2, 5.0, "o0")]
    df = spark.createDataFrame(rows, ["event_id", "event_time", "category", "quantity", "unit_price", "order_id"])
    out = sj.aggregate_batch(df, "sales", 60).collect()
    assert out[0]["revenue"] == 30.0 and out[0]["events"] == 3
    spark.stop()

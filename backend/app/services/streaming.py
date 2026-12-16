"""Streaming: event producers and a built-in event-time stream processor.

Two engines share the same semantics (see spark/jobs/streaming_job.py for the Spark version):
  * event-time tumbling windows with a watermark
  * deduplication by event_id within the watermark horizon (stateful)
  * late events older than the watermark are counted and dropped (not silently merged)
  * malformed events go to a dead-letter topic (`<topic>.dlq`) / counter
  * checkpointing of Kafka offsets + watermark + open-window state, restored on restart

STREAM_ENGINE=python runs the processor in the API (Kafka or an in-memory feed when Kafka is off).
STREAM_ENGINE=spark leaves processing to the Spark container; the API only produces events and reads status.
"""
import json
import logging
import math
import queue
import threading
import time
from collections import defaultdict
from dataclasses import dataclass, field
from datetime import datetime, timedelta

from sqlalchemy import select
from sqlalchemy.orm import Session

from ..config import get_settings
from ..db import SessionLocal
from ..metrics import STREAM_EVENTS, STREAM_LAG
from ..models import Pipeline, StreamAggregate, StreamStatus, utcnow
from .generators import Generator, malformed_message

log = logging.getLogger("datapulse.streaming")
settings = get_settings()

KINDS = {
    "sales": {"topic": "sales.events", "group_by": "category", "required": ["event_id", "event_time", "category", "quantity", "unit_price"]},
    "web": {"topic": "web.events", "group_by": "device", "required": ["event_id", "event_time", "session_id", "event_type", "device"]},
    "iot": {"topic": "iot.events", "group_by": "sensor_id", "required": ["event_id", "event_time", "sensor_id", "temperature_c"]},
}


def _parse_ts(s) -> datetime:
    return datetime.fromisoformat(str(s).replace("Z", "+00:00")).replace(tzinfo=None)


@dataclass
class WindowState:
    count: int = 0
    sum_a: float = 0.0  # revenue | duration | temperature sum
    sum_b: float = 0.0  # units | - | humidity
    max_a: float = -math.inf
    min_a: float = math.inf
    flags: int = 0  # purchases | anomalies
    distinct: set = field(default_factory=set)  # sessions

    def to_json(self):
        return {"count": self.count, "sum_a": self.sum_a, "sum_b": self.sum_b, "max_a": self.max_a if self.max_a != -math.inf else None,
                "min_a": self.min_a if self.min_a != math.inf else None, "flags": self.flags, "distinct": sorted(self.distinct)[:5000]}

    @classmethod
    def from_json(cls, d):
        w = cls(d["count"], d["sum_a"], d["sum_b"], d["max_a"] if d["max_a"] is not None else -math.inf, d["min_a"] if d["min_a"] is not None else math.inf, d["flags"], set(d["distinct"]))
        return w


class StreamProcessor:
    """Pure event-time aggregation logic (no I/O) — unit-testable."""

    def __init__(self, kind: str, window_s: int = 60, watermark_s: int = 120, iot_range=(-20.0, 60.0)):
        self.kind, self.window_s, self.watermark_delay = kind, window_s, timedelta(seconds=watermark_s)
        self.cfg = KINDS[kind]
        self.windows: dict[tuple[datetime, str], WindowState] = {}
        self.seen: dict[str, datetime] = {}
        self.max_event_time: datetime | None = None
        self.iot_range = iot_range
        self.stats = defaultdict(int)
        self.dirty: set[tuple[datetime, str]] = set()

    @property
    def watermark(self) -> datetime | None:
        return self.max_event_time - self.watermark_delay if self.max_event_time else None

    def window_start(self, ts: datetime) -> datetime:
        epoch = int(ts.timestamp())
        return datetime.fromtimestamp(epoch - epoch % self.window_s)

    def process(self, raw) -> str:
        """Returns outcome: processed | duplicate | late | dead_letter."""
        try:
            ev = json.loads(raw) if isinstance(raw, (bytes, str)) else raw
            if not isinstance(ev, dict) or any(ev.get(k) in (None, "") for k in self.cfg["required"]):
                raise ValueError("missing required fields")
            ts = _parse_ts(ev["event_time"])
            if self.kind == "sales":
                a = float(ev["quantity"]) * float(ev["unit_price"])
                b = float(ev["quantity"])
            elif self.kind == "web":
                a, b = float(ev.get("duration_ms") or 0), 0.0
            else:
                a, b = float(ev["temperature_c"]), float(ev.get("humidity_pct") or 0)
        except Exception:
            self.stats["dead_letter"] += 1
            return "dead_letter"
        eid = str(ev["event_id"])
        if eid in self.seen:
            self.stats["duplicate"] += 1
            return "duplicate"
        wm = self.watermark
        if wm and ts < wm:
            self.stats["late"] += 1
            return "late"
        self.seen[eid] = ts
        if not self.max_event_time or ts > self.max_event_time:
            self.max_event_time = ts
        key = (self.window_start(ts), str(ev.get(self.cfg["group_by"])))
        w = self.windows.setdefault(key, WindowState())
        w.count += 1
        w.sum_a += a
        w.sum_b += b
        w.max_a, w.min_a = max(w.max_a, a), min(w.min_a, a)
        if self.kind == "sales":
            w.distinct.add(ev.get("order_id"))
        elif self.kind == "web":
            w.distinct.add(ev.get("session_id"))
            w.flags += 1 if ev.get("event_type") == "purchase" else 0
        else:
            w.flags += 1 if not (self.iot_range[0] <= a <= self.iot_range[1]) else 0
        self.dirty.add(key)
        self.stats["processed"] += 1
        return "processed"

    def metrics(self, w: WindowState) -> dict:
        if self.kind == "sales":
            return {"orders": len(w.distinct), "events": w.count, "revenue": round(w.sum_a, 2), "units": int(w.sum_b), "avg_order_value": round(w.sum_a / max(len(w.distinct), 1), 2)}
        if self.kind == "web":
            return {"events": w.count, "sessions": len(w.distinct), "purchases": w.flags, "avg_duration_ms": round(w.sum_a / max(w.count, 1), 1)}
        return {"readings": w.count, "avg_temp_c": round(w.sum_a / max(w.count, 1), 2), "max_temp_c": round(w.max_a, 2), "min_temp_c": round(w.min_a, 2),
                "avg_humidity_pct": round(w.sum_b / max(w.count, 1), 1), "anomalies": w.flags}

    def take_updates(self) -> list[dict]:
        out = [{"window_start": k[0], "window_end": k[0] + timedelta(seconds=self.window_s), "group_key": k[1], "metrics": self.metrics(self.windows[k]),
                "final": bool(self.watermark and k[0] + timedelta(seconds=self.window_s) <= self.watermark)} for k in self.dirty if k in self.windows]
        self.dirty.clear()
        return out

    def evict(self) -> int:
        """Drop state that can no longer change (windows and dedupe ids behind the watermark)."""
        wm = self.watermark
        if not wm:
            return 0
        old = [k for k in self.windows if k[0] + timedelta(seconds=self.window_s) <= wm - timedelta(seconds=self.window_s)]
        for k in old:
            del self.windows[k]
        for eid in [e for e, t in self.seen.items() if t < wm - self.watermark_delay]:
            del self.seen[eid]
        return len(old)

    def snapshot(self) -> dict:
        return {"max_event_time": self.max_event_time.isoformat() if self.max_event_time else None, "stats": dict(self.stats),
                "windows": [[k[0].isoformat(), k[1], w.to_json()] for k, w in self.windows.items()], "seen": {e: t.isoformat() for e, t in list(self.seen.items())[-20000:]}}

    def restore(self, snap: dict):
        if not snap:
            return
        self.max_event_time = _parse_ts(snap["max_event_time"]) if snap.get("max_event_time") else None
        self.stats.update(snap.get("stats", {}))
        self.windows = {(_parse_ts(ws), g): WindowState.from_json(w) for ws, g, w in snap.get("windows", [])}
        self.seen = {e: _parse_ts(t) for e, t in snap.get("seen", {}).items()}


# ---------------- event producers ----------------
class Producer:
    """Publishes synthetic events to Kafka (or to in-memory queues when Kafka is disabled)."""

    def __init__(self):
        self.threads: dict[str, threading.Thread] = {}
        self.stop_flags: dict[str, threading.Event] = {}
        self.rates: dict[str, float] = {}
        self.sent: dict[str, int] = defaultdict(int)
        self.queues: dict[str, queue.Queue] = {k: queue.Queue(maxsize=50000) for k in KINDS}
        self._kp = None

    def _kafka(self):
        if self._kp is None:
            from confluent_kafka import Producer as KP

            self._kp = KP({"bootstrap.servers": settings.kafka_bootstrap, "linger.ms": 20, "client.id": "datapulse-generator"})
        return self._kp

    def emit(self, kind: str, payload: bytes, key: str | None = None):
        if settings.kafka_enabled:
            self._kafka().produce(KINDS[kind]["topic"], key=key.encode() if key else None, value=payload)
            self._kafka().poll(0)
        else:
            try:
                self.queues[kind].put_nowait(payload)
            except queue.Full:
                pass
        self.sent[kind] += 1

    def start(self, kind: str, rate: float = 5.0, malformed_rate: float = 0.01):
        self.stop(kind)
        ev = threading.Event()
        self.stop_flags[kind], self.rates[kind] = ev, rate
        gen = Generator(kind)

        def loop():
            while not ev.is_set():
                for e in gen.next():
                    self.emit(kind, json.dumps(e).encode(), e.get(KINDS[kind]["group_by"]))
                if gen.rng.random() < malformed_rate:
                    self.emit(kind, malformed_message())
                ev.wait(1.0 / max(rate, 0.1))

        t = threading.Thread(target=loop, daemon=True, name=f"gen-{kind}")
        self.threads[kind] = t
        t.start()

    def stop(self, kind: str):
        if kind in self.stop_flags:
            self.stop_flags[kind].set()
        self.threads.pop(kind, None)

    def status(self) -> dict:
        return {k: {"running": k in self.threads and self.threads[k].is_alive(), "rate_per_sec": self.rates.get(k), "sent": self.sent[k],
                    "topic": KINDS[k]["topic"] if settings.kafka_enabled else f"in-memory:{k}", "synthetic": True} for k in KINDS}


producer = Producer()


# ---------------- runner (python engine) ----------------
class StreamRunner:
    def __init__(self, pipeline_id: int):
        self.pipeline_id = pipeline_id
        self.stop_ev = threading.Event()
        self.thread: threading.Thread | None = None

    def start(self):
        self.thread = threading.Thread(target=self._run, daemon=True, name=f"stream-{self.pipeline_id}")
        self.thread.start()

    def _status(self, db: Session) -> StreamStatus:
        st = db.get(StreamStatus, self.pipeline_id)
        if not st:
            st = StreamStatus(pipeline_id=self.pipeline_id, engine="python", status="running")
            db.add(st)
        return st

    def _flush(self, db: Session, p: Pipeline, proc: StreamProcessor, rate: float, lag, offsets: dict):
        for u in proc.take_updates():
            row = db.scalar(select(StreamAggregate).where(StreamAggregate.pipeline_id == p.id, StreamAggregate.window_start == u["window_start"], StreamAggregate.group_key == u["group_key"]))
            if row:
                row.metrics = {**u["metrics"], "final": u["final"]}
            else:
                db.add(StreamAggregate(workspace_id=p.workspace_id, pipeline_id=p.id, window_start=u["window_start"], window_end=u["window_end"], group_key=u["group_key"], metrics={**u["metrics"], "final": u["final"]}))
        proc.evict()
        st = self._status(db)
        st.engine, st.status, st.error = "python", "running", None
        st.events_total = int(sum(proc.stats.values()))
        st.events_per_sec, st.late_events, st.duplicates, st.dead_letters = round(rate, 2), proc.stats["late"], proc.stats["duplicate"], proc.stats["dead_letter"]
        st.watermark, st.consumer_lag, st.last_batch_at = proc.watermark, lag, utcnow()
        st.checkpoint = {"offsets": offsets, "state": proc.snapshot(), "saved_at": utcnow().isoformat()}
        db.commit()
        if lag is not None:
            STREAM_LAG.labels(pipeline=p.name).set(lag)

    def _run(self):
        db = SessionLocal()
        consumer = None
        try:
            p = db.get(Pipeline, self.pipeline_id)
            cfg = p.stream_config
            kind = cfg.get("kind", "sales")
            proc = StreamProcessor(kind, int(cfg.get("window_seconds", 60)), int(cfg.get("watermark_seconds", 120)))
            st = self._status(db)
            proc.restore((st.checkpoint or {}).get("state"))  # resume from checkpoint
            offsets: dict = (st.checkpoint or {}).get("offsets", {})
            db.commit()
            dlq_topic = KINDS[kind]["topic"] + ".dlq"
            if settings.kafka_enabled:
                from confluent_kafka import Consumer, TopicPartition

                consumer = Consumer({"bootstrap.servers": settings.kafka_bootstrap, "group.id": f"datapulse-stream-{p.id}", "enable.auto.commit": False, "auto.offset.reset": "earliest"})
                consumer.subscribe([KINDS[kind]["topic"]], on_assign=lambda c, parts: c.assign([TopicPartition(tp.topic, tp.partition, offsets.get(str(tp.partition), tp.offset)) for tp in parts]))
            last_flush, window_count, window_start = time.time(), 0, time.time()
            while not self.stop_ev.is_set():
                batch = []
                if consumer:
                    for m in consumer.consume(num_messages=500, timeout=0.5):
                        if not m.error():
                            batch.append(m.value())
                            offsets[str(m.partition())] = m.offset() + 1
                else:
                    q = producer.queues[kind]
                    try:
                        batch.append(q.get(timeout=0.5))
                        while len(batch) < 500:
                            batch.append(q.get_nowait())
                    except queue.Empty:
                        pass
                for raw in batch:
                    outcome = proc.process(raw)
                    STREAM_EVENTS.labels(pipeline=p.name, outcome=outcome).inc()
                    if outcome == "dead_letter" and consumer:
                        producer._kafka().produce(dlq_topic, value=raw)
                window_count += len(batch)
                if time.time() - last_flush >= 2:
                    lag = None
                    if consumer:
                        try:
                            lag = 0
                            for tp in consumer.assignment():
                                lo, hi = consumer.get_watermark_offsets(tp, timeout=1)
                                lag += max(hi - offsets.get(str(tp.partition), lo), 0)
                        except Exception:
                            lag = None
                    rate = window_count / max(time.time() - window_start, 1e-6)
                    self._flush(db, p, proc, rate, lag, offsets)
                    if consumer:
                        consumer.commit(asynchronous=False)  # commit only after state is checkpointed
                    last_flush, window_count, window_start = time.time(), 0, time.time()
        except Exception as e:
            log.exception("stream %s crashed", self.pipeline_id)
            db.rollback()
            st = self._status(db)
            st.status, st.error = "failed", str(e)[:500]
            db.commit()
        finally:
            st = db.get(StreamStatus, self.pipeline_id)
            if st and st.status == "running":
                st.status = "stopped"
                db.commit()
            if consumer:
                consumer.close()
            db.close()


class StreamManager:
    def __init__(self):
        self.runners: dict[int, StreamRunner] = {}

    def start(self, pipeline_id: int):
        if settings.stream_engine != "python":
            return False
        if pipeline_id in self.runners and self.runners[pipeline_id].thread and self.runners[pipeline_id].thread.is_alive():
            return True
        r = StreamRunner(pipeline_id)
        self.runners[pipeline_id] = r
        r.start()
        return True

    def stop(self, pipeline_id: int):
        r = self.runners.pop(pipeline_id, None)
        if r:
            r.stop_ev.set()
            if r.thread:
                r.thread.join(timeout=5)

    def stop_all(self):
        for pid in list(self.runners):
            self.stop(pid)
        for k in KINDS:
            producer.stop(k)


streams = StreamManager()

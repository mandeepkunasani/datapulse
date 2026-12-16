"""Synthetic event generators for demos: retail sales, website activity and IoT sensors.

ALL generated data is synthetic and every record carries `_synthetic: true`.
Generators can inject realistic faults: duplicates, late-arriving events, malformed values and
out-of-range sensor readings, so the validation, dedupe and late-data handling are exercised.
"""
import json
import random
import uuid
from datetime import datetime, timedelta, timezone

PRODUCTS = [
    ("P-100", "Wireless Earbuds", "electronics", 59.0), ("P-101", "Smartwatch", "electronics", 199.0), ("P-102", "USB-C Charger", "electronics", 19.0),
    ("P-200", "Running Shoes", "apparel", 89.0), ("P-201", "Rain Jacket", "apparel", 120.0), ("P-202", "Cotton T-Shirt", "apparel", 15.0),
    ("P-300", "Coffee Beans 1kg", "grocery", 22.0), ("P-301", "Green Tea", "grocery", 9.5), ("P-302", "Olive Oil", "grocery", 14.0),
    ("P-400", "Desk Lamp", "home", 35.0), ("P-401", "Throw Pillow", "home", 18.0), ("P-402", "Cookware Set", "home", 149.0),
]
REGIONS = ["north", "south", "east", "west"]
CHANNELS = ["web", "mobile", "store"]
PAGES = ["/", "/products", "/product/p-100", "/product/p-101", "/cart", "/checkout", "/search", "/blog", "/account"]
DEVICES_WEB = ["desktop", "mobile", "tablet"]
SENSORS = [f"sensor-{i:02d}" for i in range(1, 13)]
SITES = {"sensor-01": "plant-a", "sensor-02": "plant-a", "sensor-03": "plant-a", "sensor-04": "plant-a", "sensor-05": "plant-b", "sensor-06": "plant-b",
         "sensor-07": "plant-b", "sensor-08": "plant-b", "sensor-09": "warehouse", "sensor-10": "warehouse", "sensor-11": "warehouse", "sensor-12": "warehouse"}


def _now():
    return datetime.now(timezone.utc).replace(tzinfo=None)


class Generator:
    def __init__(self, kind: str, seed: int | None = None, duplicate_rate=0.02, late_rate=0.03, malformed_rate=0.01):
        if kind not in ("sales", "web", "iot"):
            raise ValueError("kind must be sales, web or iot")
        self.kind = kind
        self.rng = random.Random(seed)
        self.dup, self.late, self.bad = duplicate_rate, late_rate, malformed_rate
        self._last: dict | None = None
        self._sessions = [uuid.UUID(int=self.rng.getrandbits(128)).hex[:12] for _ in range(80)]

    def _event(self, ts: datetime) -> dict:
        r = self.rng
        eid = uuid.UUID(int=r.getrandbits(128)).hex
        if self.kind == "sales":
            pid, name, cat, price = r.choice(PRODUCTS)
            qty = r.choices([1, 2, 3, 4, 5], [60, 20, 10, 6, 4])[0]
            return {"event_id": eid, "event_time": ts.isoformat(), "order_id": f"O-{r.randint(100000, 999999)}", "customer_id": f"C-{r.randint(1, 500):04d}",
                    "product_id": pid, "category": cat, "quantity": qty, "unit_price": round(price * r.uniform(0.9, 1.05), 2),
                    "region": r.choice(REGIONS), "channel": r.choice(CHANNELS), "_synthetic": True}
        if self.kind == "web":
            sess = r.choice(self._sessions)
            if r.random() < 0.05:
                self._sessions[self._sessions.index(sess)] = uuid.UUID(int=r.getrandbits(128)).hex[:12]
            return {"event_id": eid, "event_time": ts.isoformat(), "session_id": sess, "user_id": f"U-{abs(hash(sess)) % 400:04d}",
                    "page": r.choice(PAGES), "event_type": r.choices(["page_view", "click", "add_to_cart", "purchase"], [70, 20, 7, 3])[0],
                    "device": r.choice(DEVICES_WEB), "duration_ms": int(r.lognormvariate(8, 0.8)), "_synthetic": True}
        sid = r.choice(SENSORS)
        base = 22 + SENSORS.index(sid) * 0.8
        temp = round(r.gauss(base, 1.5), 2)
        if r.random() < 0.02:
            temp = round(r.choice([r.uniform(85, 120), r.uniform(-60, -30)]), 2)  # faulty reading
        return {"event_id": eid, "event_time": ts.isoformat(), "sensor_id": sid, "site": SITES[sid], "temperature_c": temp,
                "humidity_pct": round(min(100, max(0, r.gauss(45, 8))), 1), "battery_pct": round(r.uniform(20, 100), 1), "_synthetic": True}

    def next(self, ts: datetime | None = None) -> list[dict]:
        """Return 1+ events for 'now' (may include a duplicate or a late event)."""
        ts = ts or _now()
        r = self.rng
        out = []
        if self._last and r.random() < self.dup:
            out.append(dict(self._last))  # exact duplicate (same event_id)
        ev_ts = ts - timedelta(seconds=r.randint(90, 600)) if r.random() < self.late else ts
        ev = self._event(ev_ts)
        if r.random() < self.bad:
            key = {"sales": "quantity", "web": "duration_ms", "iot": "temperature_c"}[self.kind]
            ev[key] = r.choice(["n/a", "", "ERR"])
        out.append(ev)
        self._last = ev
        return out

    def batch(self, n: int, start: datetime, end: datetime) -> list[dict]:
        span = (end - start).total_seconds()
        rows = []
        while len(rows) < n:
            rows.extend(self.next(start + timedelta(seconds=self.rng.uniform(0, span))))
        return rows[:n]


def malformed_message() -> bytes:
    return b'{"event_id": "broken", "event_time": '  # truncated JSON -> dead letter


def products_rows() -> list[dict]:
    return [{"product_id": p, "product_name": n, "category": c, "list_price": pr} for p, n, c, pr in PRODUCTS]


def customers_rows(n: int = 500, seed: int = 3) -> list[dict]:
    r = random.Random(seed)
    tiers = ["bronze", "silver", "gold", "platinum"]
    return [{"customer_id": f"C-{i:04d}", "segment": r.choice(["consumer", "small_business", "enterprise"]), "tier": r.choices(tiers, [50, 30, 15, 5])[0],
             "signup_date": (datetime(2023, 1, 1) + timedelta(days=r.randint(0, 900))).date().isoformat(), "region": r.choice(REGIONS)} for i in range(1, n + 1)]


def to_json_bytes(ev: dict) -> bytes:
    return json.dumps(ev).encode()

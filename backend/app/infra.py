"""Shared infrastructure clients with graceful in-memory fallbacks.

Redis powers rate limiting, worker heartbeats and cross-process alert fan-out.
When REDIS_URL is empty (tests, bare local run) everything falls back to process memory.
"""
import json
import logging
import threading
import time
from collections import defaultdict

from fastapi import HTTPException, Request

from .config import get_settings

log = logging.getLogger("datapulse.infra")
settings = get_settings()

_redis = None
_redis_checked = False


def get_redis():
    global _redis, _redis_checked
    if _redis_checked:
        return _redis
    _redis_checked = True
    if not settings.redis_url:
        return None
    try:
        import redis

        r = redis.Redis.from_url(settings.redis_url, decode_responses=True, socket_timeout=2)
        r.ping()
        _redis = r
    except Exception as e:  # pragma: no cover - depends on environment
        log.warning("Redis unavailable (%s); using in-memory fallbacks", e)
        _redis = None
    return _redis


class _MemoryKV:
    def __init__(self):
        self.lock = threading.Lock()
        self.counters: dict[str, tuple[int, float]] = defaultdict(lambda: (0, 0.0))
        self.values: dict[str, str] = {}

    def incr_window(self, key: str, window: int) -> int:
        with self.lock:
            count, start = self.counters[key]
            now = time.time()
            if now - start >= window:
                count, start = 0, now
            count += 1
            self.counters[key] = (count, start)
            return count


memory_kv = _MemoryKV()


def rate_limit(key: str, limit: int, window: int = 60) -> None:
    r = get_redis()
    bucket = f"rl:{key}:{int(time.time() // window)}"
    if r is not None:
        n = r.incr(bucket)
        if n == 1:
            r.expire(bucket, window)
    else:
        n = memory_kv.incr_window(f"rl:{key}", window)
    if n > limit:
        raise HTTPException(status_code=429, detail="Rate limit exceeded; slow down")


def client_key(request: Request) -> str:
    return request.client.host if request.client else "unknown"


def set_value(key: str, value: dict, ttl: int | None = None) -> None:
    r = get_redis()
    raw = json.dumps(value, default=str)
    if r is not None:
        r.set(key, raw, ex=ttl)
    else:
        memory_kv.values[key] = raw


def get_value(key: str) -> dict | None:
    r = get_redis()
    raw = r.get(key) if r is not None else memory_kv.values.get(key)
    return json.loads(raw) if raw else None

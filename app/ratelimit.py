"""Fixed-window rate limiting per API key.

Redis is the shared limiter when REDIS_URL is set (correct across replicas);
the in-memory limiter is the local/single-replica fallback. If Redis is
configured but unreachable we fail open to in-memory and log it: dropping
telemetry because the limiter is down is worse than a softer limit, and the
database unique constraint still protects correctness.
"""

from __future__ import annotations

import logging
import threading
import time

logger = logging.getLogger(__name__)


class InMemoryLimiter:
    def __init__(self, limit_per_minute: int):
        self.limit = limit_per_minute
        self._lock = threading.Lock()
        self._windows: dict[tuple[str, int], int] = {}

    def allow(self, key: str, now: float | None = None) -> bool:
        window = int((now if now is not None else time.time()) // 60)
        with self._lock:
            # Drop stale windows so the dict cannot grow unboundedly.
            self._windows = {
                k: v for k, v in self._windows.items() if k[1] >= window - 1
            }
            current = self._windows.get((key, window), 0)
            if current >= self.limit:
                return False
            self._windows[(key, window)] = current + 1
            return True


class RedisLimiter:
    def __init__(self, redis_url: str, limit_per_minute: int):
        import redis  # local import: optional at runtime

        self.limit = limit_per_minute
        self._client = redis.Redis.from_url(
            redis_url, socket_connect_timeout=2, socket_timeout=2
        )
        self._client.ping()
        self._fallback = InMemoryLimiter(limit_per_minute)

    def allow(self, key: str, now: float | None = None) -> bool:
        window = int((now if now is not None else time.time()) // 60)
        redis_key = f"ratelimit:{key}:{window}"
        try:
            pipe = self._client.pipeline()
            pipe.incr(redis_key)
            pipe.expire(redis_key, 120)
            count, _ = pipe.execute()
        except Exception:  # noqa: BLE001 - deliberate fail-open, see module doc
            logger.warning("redis rate limiter unavailable; failing open")
            return self._fallback.allow(key, now)
        return int(count) <= self.limit


def build_limiter(redis_url: str | None, limit_per_minute: int):
    if redis_url:
        try:
            return RedisLimiter(redis_url, limit_per_minute)
        except Exception:  # noqa: BLE001
            logger.warning("could not connect to redis; using in-memory limiter")
    return InMemoryLimiter(limit_per_minute)

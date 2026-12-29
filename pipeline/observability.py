"""Logging, metrics and failure injection shared by all workers.

Metrics are counters in one Redis hash ("metrics"), incremented by every worker instance.
tools/status.py and the experiment scripts read them. A metrics failure never stops the pipeline.
"""
import logging
import os
import random

import redis

from .config import settings

METRICS_KEY = "metrics"
_redis: redis.Redis | None = None


def setup_logging(name: str) -> logging.Logger:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(message)s")
    for noisy in ("httpx", "httpcore", "neo4j"):
        logging.getLogger(noisy).setLevel(logging.WARNING)
    return logging.getLogger(name)


def _client() -> redis.Redis:
    global _redis
    if _redis is None:
        _redis = redis.Redis.from_url(settings.redis_url)
    return _redis


def incr(name: str, amount: float = 1) -> None:
    try:
        _client().hincrbyfloat(METRICS_KEY, name, amount)
    except redis.RedisError:
        pass


def read_metrics() -> dict[str, float]:
    return {k.decode(): float(v) for k, v in _client().hgetall(METRICS_KEY).items()}


def reset_metrics() -> None:
    _client().delete(METRICS_KEY)


def maybe_crash(stage: str) -> None:
    """Failure injection: with probability CRASH_PROB, kill the process immediately.

    Called after a message was processed and its outputs were written, but before its offset
    is committed. os._exit skips all cleanup, like a real crash (no graceful shutdown, no commit).
    """
    if settings.crash_prob > 0 and random.random() < settings.crash_prob:
        incr(f"crashes_{stage}")
        logging.getLogger(stage).warning("INJECTED CRASH before offset commit")
        os._exit(1)

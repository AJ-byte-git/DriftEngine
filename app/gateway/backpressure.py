"""
app/gateway/backpressure.py
───────────────────────────
Backpressure guard (plan.md § Layer 2 — Backpressure Guard).

``queue_depth`` is **derived from stream state, never counted** — an ``INCR``/``DECR``
counter drifts on a worker crash or a lost ACK; stream state cannot.

Queue depth = ``lag + pending``, per worker stream
--------------------------------------------------
For each stream in ``worker_stream_names()``, ``XINFO GROUPS <stream>`` is read and
the ``CONSUMER_GROUP`` entry gives:

- ``lag``     — entries added to the stream that the group has **not yet been delivered**;
- ``pending`` — entries delivered to a consumer and **not yet acknowledged** (the PEL).

Their sum is exactly the jobs that are queued or running: nothing is counted twice.

Why this replaces Amendment A5's ``XLEN + XPENDING``: ``XLEN`` counts every entry
still stored in the stream, including entries that were already *delivered* (they
sit in the PEL, and also in the stream until ``XDEL``/``XTRIM`` removes them), and
``XPENDING`` counts those same delivered entries again.  Every in-flight job was
therefore counted twice, and acknowledged-but-not-yet-trimmed entries counted
as queued forever.  ``lag + pending`` has neither problem (see plan.md A11).

Edge cases
----------
- Missing stream or missing consumer group → that stream counts 0.
- ``lag`` is nil (Redis cannot compute it after an ``XDEL``/``XTRIM`` past the group's
  position) → that stream falls back to ``XLEN``, an upper bound that already
  includes the pending entries (so ``pending`` is not added on top).
  Workers delete entries as they acknowledge them, so the stream only holds
  queued and running jobs and this fallback is exact in practice.
- Redis unreachable → fail-open: ``check_backpressure`` lets the request through
  (WARNING, rate-limited); the enqueue step then rejects it with its own 503.

Delayed jobs
------------
A job waiting out its ``DB_UNAVAILABLE`` re-queue delay is in the worker's delayed
set, not in the stream, so it is not part of ``lag + pending``.  It is reported
separately and **is** counted against ``max_queue_depth``: otherwise a database
outage would move the backlog out of sight and admission would be unbounded.
"""

from __future__ import annotations

import asyncio
import logging

from fastapi import HTTPException, status
from redis.exceptions import ResponseError

from app.cache import get_redis
from app.config import settings
from app.gateway import REDIS_OP_TIMEOUT_S, warn_redis_unavailable
from app.queue.streams import (
    CONSUMER_GROUP,
    delayed_set_name,
    worker_name,
    worker_stream_names,
)

logger = logging.getLogger(__name__)

RETRY_AFTER_S = 30


def _is_missing_key(result: object) -> bool:
    return isinstance(result, ResponseError) and "no such key" in str(result).lower()


async def get_queue_stats() -> list[dict]:
    """Per worker: ``{worker_id, lag, pending, depth, delayed}``.

    One pipelined round trip.  Raises on Redis errors; ``check_backpressure`` is
    the fail-open entry point.
    """
    redis = get_redis()
    streams = worker_stream_names()

    async with redis.pipeline(transaction=False) as pipe:
        for i, stream in enumerate(streams):
            pipe.xinfo_groups(stream)
            pipe.zcard(delayed_set_name(i))
        results = await pipe.execute(raise_on_error=False)

    stats = []
    for i, stream in enumerate(streams):
        groups, delayed = results[2 * i], results[2 * i + 1]
        if _is_missing_key(groups):
            groups = []                   # no such stream
        for result in (groups, delayed):
            if isinstance(result, Exception):
                raise result
        lag = pending = 0
        # A stream without the consumer group counts 0.
        group = next((g for g in groups if g.get("name") == CONSUMER_GROUP), None)
        if group is not None:
            pending = int(group.get("pending") or 0)
            lag = group.get("lag")
            if lag is None:
                lag = max(0, int(await redis.xlen(stream)) - pending)
        stats.append({
            "worker_id": worker_name(i),
            "lag": int(lag),
            "pending": pending,
            "depth": int(lag) + pending,
            "delayed": int(delayed),
        })
    return stats


async def get_queue_depth() -> int:
    """Total ``lag + pending`` across all worker streams.  Raises on Redis errors."""
    return sum(s["depth"] for s in await get_queue_stats())


async def check_backpressure() -> None:
    """Raise HTTP 503 (``Retry-After: 30``) when the queue is over ``max_queue_depth``.

    Fail-open: returns normally if Redis is unreachable.
    """
    try:
        stats = await asyncio.wait_for(get_queue_stats(), timeout=REDIS_OP_TIMEOUT_S)
    except asyncio.CancelledError:
        raise
    except Exception as exc:  # noqa: BLE001 — fail-open
        warn_redis_unavailable("backpressure", "queue depth", exc)
        return

    depth = sum(s["depth"] + s["delayed"] for s in stats)
    if depth > settings.max_queue_depth:
        logger.warning(
            "backpressure: queue depth %d > max %d — rejecting with 503",
            depth, settings.max_queue_depth,
        )
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail=(
                f"Ingestion queue is at capacity ({depth} jobs waiting or running, "
                f"limit {settings.max_queue_depth}). Retry later."
            ),
            headers={"Retry-After": str(RETRY_AFTER_S)},
        )

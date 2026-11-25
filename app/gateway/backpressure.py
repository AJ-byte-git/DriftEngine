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
- Redis unreachable → fail-open: ``check_backpressure`` lets the request through
  (WARNING, rate-limited).  In Phase 2 nothing is enqueued yet, so the depth is 0.
"""

from __future__ import annotations

import asyncio
import logging

from fastapi import HTTPException, status
from redis.exceptions import ResponseError

from app.cache import get_redis
from app.config import settings
from app.gateway import REDIS_OP_TIMEOUT_S, warn_redis_unavailable
from app.queue.streams import CONSUMER_GROUP, worker_stream_names

logger = logging.getLogger(__name__)

RETRY_AFTER_S = 30


def _is_missing_key(result: object) -> bool:
    return isinstance(result, ResponseError) and "no such key" in str(result).lower()


async def get_queue_depth() -> int:
    """Total ``lag + pending`` across all worker streams.

    One pipelined round trip (``XINFO GROUPS`` per stream).  Raises on Redis
    errors; ``check_backpressure`` is the fail-open entry point.
    """
    redis = get_redis()
    streams = worker_stream_names()

    async with redis.pipeline(transaction=False) as pipe:
        for stream in streams:
            pipe.xinfo_groups(stream)
        results = await pipe.execute(raise_on_error=False)

    depth = 0
    for stream, result in zip(streams, results):
        if _is_missing_key(result):
            continue                      # no such stream
        if isinstance(result, Exception):
            raise result
        group = next((g for g in result if g.get("name") == CONSUMER_GROUP), None)
        if group is None:
            continue                      # stream without the consumer group
        lag = group.get("lag")
        if lag is None:
            depth += int(await redis.xlen(stream))   # upper bound; includes pending
        else:
            depth += int(lag) + int(group.get("pending") or 0)
    return depth


async def check_backpressure() -> None:
    """Raise HTTP 503 (``Retry-After: 30``) when the queue is over ``max_queue_depth``.

    Fail-open: returns normally if Redis is unreachable.
    """
    try:
        depth = await asyncio.wait_for(get_queue_depth(), timeout=REDIS_OP_TIMEOUT_S)
    except asyncio.CancelledError:
        raise
    except Exception as exc:  # noqa: BLE001 — fail-open
        warn_redis_unavailable("backpressure", "queue depth", exc)
        return

    if depth > settings.max_queue_depth:
        logger.warning(
            "backpressure: queue depth %d > max %d — rejecting with 503",
            depth, settings.max_queue_depth,
        )
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail=(
                f"Ingestion queue is at capacity ({depth} jobs queued or running, "
                f"limit {settings.max_queue_depth}). Retry later."
            ),
            headers={"Retry-After": str(RETRY_AFTER_S)},
        )

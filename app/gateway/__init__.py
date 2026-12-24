"""
app/gateway
───────────
Gateway checks that run in ``POST /ingest`` and ``/ingest/sync`` before the job is enqueued
(docs/extended-features/plan.md § Layer 2):

    rate_limiter   — 429 + Retry-After per source_id
    idempotency    — X-Idempotency-Key request dedup (409 / 422 / replay) and DDL dedup
    backpressure   — 503 + Retry-After: 30 when the worker queues are full

Redis is not on the critical write path (plan.md CAP table): every check here
**fails open** when Redis is unreachable — the request is let through and a
rate-limited WARNING is logged.  Enqueueing (``app.queue.jobs``) does not fail open.
"""

from __future__ import annotations

import logging
import time

_WARN_INTERVAL_S = 30.0
_last_warning: dict[str, float] = {}

# Upper bound on every gateway round trip to Redis, so a hung Redis cannot stall /ingest.
REDIS_OP_TIMEOUT_S = 1.0


def warn_redis_unavailable(component: str, op: str, exc: BaseException) -> None:
    """Log "Redis unavailable — failing open" at most once per 30 s per component."""
    now = time.monotonic()
    last = _last_warning.get(component)
    if last is None or now - last >= _WARN_INTERVAL_S:
        _last_warning[component] = now
        logging.getLogger(f"app.gateway.{component}").warning(
            "%s: Redis unavailable during %s (%s: %s) — failing open",
            component, op, type(exc).__name__, exc,
        )
    else:
        logging.getLogger(f"app.gateway.{component}").debug(
            "%s: Redis unavailable during %s (%s)", component, op, exc
        )

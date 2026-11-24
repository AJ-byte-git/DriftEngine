"""
app/resilience/connectivity_guard.py
────────────────────────────────────
Primary connectivity guard (docs/extended-features/plan.md § Layer 7
"Primary Connectivity Guard").

``check_primary(timeout_s)`` runs ``SELECT 1`` on the **primary pool** and
returns True/False.  It is a TCP/session liveness probe, not a consistency
guarantee (see plan.md § "New node: connectivity_guard_node.py").

- One probe, **no retry**: the pool is used directly (``pool.connection()``),
  not ``get_connection()``, whose acquisition is wrapped in ``retry``.
- ``timeout_s`` (default ``settings.guard_timeout_s`` = 2 s) bounds the whole
  probe: acquiring the connection *and* running the query.
- Never raises (cancellation excepted).  A failure — pool not initialised,
  pool timeout, connection error, query error, overall timeout — returns False
  and logs a partition event at WARNING with a UTC timestamp.
"""

from __future__ import annotations

import asyncio
import logging
import time
from datetime import datetime, timezone

from app.config import settings
from app.db.connection import get_pool

logger = logging.getLogger(__name__)


async def _probe(timeout_s: float) -> None:
    pool = get_pool()  # RuntimeError if init_pool() has not run → unreachable
    async with pool.connection(timeout=timeout_s) as conn:
        await conn.execute("SELECT 1")


async def check_primary(timeout_s: float | None = None) -> bool:
    """Return True if the primary answers ``SELECT 1`` within *timeout_s*."""
    timeout = float(settings.guard_timeout_s if timeout_s is None else timeout_s)
    started = time.monotonic()
    try:
        await asyncio.wait_for(_probe(timeout), timeout=timeout)
    except asyncio.CancelledError:
        raise
    except Exception as exc:  # noqa: BLE001 — contract: never raise
        elapsed_ms = (time.monotonic() - started) * 1000
        logger.warning(
            "connectivity_guard: PARTITION EVENT at %s — primary unreachable "
            "(%s: %s) after %.0f ms (timeout %.1fs)",
            datetime.now(timezone.utc).isoformat(timespec="milliseconds"),
            type(exc).__name__, exc or "timed out", elapsed_ms, timeout,
        )
        return False
    logger.debug(
        "connectivity_guard: primary reachable (%.1f ms)",
        (time.monotonic() - started) * 1000,
    )
    return True

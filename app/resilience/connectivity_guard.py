"""
app/resilience/connectivity_guard.py
────────────────────────────────────
Primary connectivity guard (docs/extended-features/plan.md § Layer 7
"Primary Connectivity Guard").

``check_primary(timeout_s)`` runs ``SELECT 1`` against the **primary** and
returns True/False.  It is a TCP/session liveness probe, not a consistency
guarantee (see plan.md § "New node: connectivity_guard_node.py").

- Own connection (master decision 25): the probe opens a dedicated,
  short-lived ``psycopg.AsyncConnection`` to the primary, runs ``SELECT 1`` and
  closes it.  It never borrows from ``primary_pool``, so a saturated pool or a
  stale pooled connection cannot produce a false ``DB_UNAVAILABLE``.
  Target: the primary pool's conninfo when the pool is initialised (the server
  the graph nodes will actually use), otherwise ``settings.postgres_dsn``.
- One probe, **no retry**.
- ``timeout_s`` (default ``settings.guard_timeout_s`` = 2 s) bounds the whole
  probe — libpq ``connect_timeout`` plus an outer ``asyncio.wait_for`` covering
  connect, query and close.
- Never raises (cancellation excepted).  A failure — connection refused, auth
  error, query error, overall timeout — returns False and logs a partition
  event at WARNING with a UTC timestamp.  The DSN (it contains the password)
  is never logged.
"""

from __future__ import annotations

import asyncio
import logging
import math
import time
from datetime import datetime, timezone

import psycopg

from app.config import settings
from app.db import connection as db_connection

logger = logging.getLogger(__name__)


def _primary_conninfo() -> str:
    """Conninfo of the primary: the live pool's, else POSTGRES_DSN."""
    pool = db_connection.primary_pool
    if pool is not None:
        return pool.conninfo
    return db_connection._to_conninfo(settings.postgres_dsn)


async def _probe(timeout_s: float) -> None:
    """Open a dedicated connection, ``SELECT 1``, close.  Raises on failure."""
    conn = await psycopg.AsyncConnection.connect(
        _primary_conninfo(),
        autocommit=True,
        # libpq takes whole seconds (values < 2 are raised to 2 by libpq);
        # the outer wait_for enforces the exact limit.
        connect_timeout=max(1, math.ceil(timeout_s)),
    )
    try:
        await conn.execute("SELECT 1")
    finally:
        await conn.close()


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

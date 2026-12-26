"""
app/db/connection.py
────────────────────
Provides the application-wide psycopg3 async connection pools.

Two pools enforce the CQRS read/write boundary at the application layer
(docs/extended-features/plan.md § Layer 5):

- ``primary_pool`` — write pool (min=2, max=10).  Used by every graph node and
  every existing call site via ``get_pool()`` / ``get_connection()``.
- ``replica_pool`` — read pool (min=2, max=20).  Opened with
  ``default_transaction_read_only=on`` so any write through it is rejected by
  PostgreSQL (SQLSTATE 25006).  Its DSN is ``REPLICA_POSTGRES_DSN`` when set,
  otherwise the primary DSN — locally both pools point at the same instance.
  Used via ``get_replica_pool()`` / ``get_replica_connection()``.

Rules (from AGENT.md):
- Driver: psycopg3 (psycopg[binary,pool]) async interface only.
- All connections must come from these pools — no module creates its own connection.
- DDL must never run with autocommit=True.

Resilience (plan.md § Layer 7, master decision 25):
- Both pools run ``AsyncConnectionPool.check_connection`` on every checkout,
  so a connection killed server-side (DB restart, idle-TCP kill,
  ``pg_terminate_backend``) is discarded and replaced transparently.
- *Acquiring* a connection in ``get_connection()`` / ``get_replica_connection()``
  is retried with exponential backoff + full jitter on **connection errors
  only** (``psycopg.OperationalError``).  ``PoolTimeout`` (the pool already
  waited its full timeout), ``PoolClosed`` and ``TooManyRequests`` are never
  retried, so the worst-case wait stays one pool timeout.
- Only the acquisition is retried — the statements run on the yielded
  connection (DDL, INSERT, DLQ and memory writes) are never retried.
"""

import logging
from collections.abc import Sequence
from contextlib import asynccontextmanager
from typing import Any, AsyncGenerator

import psycopg
import psycopg_pool
from psycopg import AsyncConnection, AsyncCursor

from app.config import settings
from app.resilience.retry import retry

logger = logging.getLogger(__name__)

# Module-level pool instances; initialised by `init_pool()` at application startup.
primary_pool: psycopg_pool.AsyncConnectionPool | None = None
replica_pool: psycopg_pool.AsyncConnectionPool | None = None

# libpq options applied to every replica connection: reject all writes.
_REPLICA_OPTIONS = "-c default_transaction_read_only=on"


def _to_conninfo(dsn: str) -> str:
    """Convert the SQLAlchemy-style DSN scheme to the plain libpq one.

    The POSTGRES_DSN env var uses the postgresql+psycopg:// scheme; psycopg3
    itself expects plain postgresql://.
    """
    return dsn.replace("postgresql+psycopg://", "postgresql://")


async def init_pool() -> None:
    """Create and open the primary and replica async connection pools.

    Called once from the FastAPI lifespan startup hook in app/main.py.
    Subsequent calls are no-ops if the pools are already open.
    """
    global primary_pool, replica_pool

    if primary_pool is not None:
        logger.debug("Connection pools already initialised — skipping.")
        return

    primary = psycopg_pool.AsyncConnectionPool(
        conninfo=_to_conninfo(settings.postgres_dsn),
        min_size=2,
        max_size=10,
        check=psycopg_pool.AsyncConnectionPool.check_connection,
        open=False,  # we open explicitly below so startup errors surface cleanly
    )
    replica = psycopg_pool.AsyncConnectionPool(
        conninfo=_to_conninfo(settings.effective_replica_dsn),
        min_size=2,
        max_size=20,
        kwargs={"options": _REPLICA_OPTIONS},
        check=psycopg_pool.AsyncConnectionPool.check_connection,
        open=False,
    )

    logger.info("Initialising primary connection pool (min=2, max=10).")
    await primary.open()
    try:
        logger.info("Initialising replica connection pool (min=2, max=20, read-only).")
        await replica.open()
    except Exception:
        # Don't leak the primary pool if the replica pool fails to open.
        await primary.close()
        raise

    primary_pool, replica_pool = primary, replica
    logger.info("Connection pools ready.")


async def close_pool() -> None:
    """Drain and close both pools gracefully.

    Called from the FastAPI lifespan shutdown hook.
    """
    global primary_pool, replica_pool

    if primary_pool is None and replica_pool is None:
        return

    logger.info("Closing connection pools.")
    pools = (replica_pool, primary_pool)
    primary_pool = None
    replica_pool = None
    for pool in pools:
        if pool is not None:
            await pool.close()
    logger.info("Connection pools closed.")


def get_pool() -> psycopg_pool.AsyncConnectionPool:
    """Return the active **primary** (write) pool.

    Signature and behaviour are unchanged for existing call sites.
    Raises RuntimeError if called before init_pool() has been awaited.
    """
    if primary_pool is None:
        raise RuntimeError(
            "Connection pool is not initialised. "
            "Ensure init_pool() is awaited during application startup."
        )
    return primary_pool


def get_replica_pool() -> psycopg_pool.AsyncConnectionPool:
    """Return the active read-only replica pool.

    Raises RuntimeError if called before init_pool() has been awaited.
    """
    if replica_pool is None:
        raise RuntimeError(
            "Replica connection pool is not initialised. "
            "Ensure init_pool() is awaited during application startup."
        )
    return replica_pool


async def execute_single(
    conn: AsyncConnection, sql: str, params: Sequence[Any] | None = None
) -> AsyncCursor:
    """Execute *sql*, which PostgreSQL rejects if it holds more than one statement.

    Use this for every statement that is not a literal in our own code.  A plain
    ``conn.execute(sql)`` without parameters uses the simple query protocol, which runs
    ``a; b; c`` as three statements.  ``binary=True`` makes psycopg use the extended
    protocol, where the server refuses that with a syntax error (42601).

    Never server-prepared: a plan prepared before a schema change keeps the old
    parameter types on this pooled connection.
    """
    return await conn.execute(sql, params, binary=True, prepare=False)


# Pool-level errors that must never be retried: PoolTimeout already waited the
# whole pool timeout; PoolClosed / TooManyRequests are not connection blips.
# (All three subclass psycopg.OperationalError.)
_NO_RETRY_POOL_ERRORS = (
    psycopg_pool.PoolTimeout,
    psycopg_pool.PoolClosed,
    psycopg_pool.TooManyRequests,
)


@retry(
    retry_on=(psycopg.OperationalError,),
    never_retry=_NO_RETRY_POOL_ERRORS,
    name="db.acquire_connection",
)
async def _acquire(pool: psycopg_pool.AsyncConnectionPool) -> AsyncConnection:
    """Get a connection from *pool*; connection errors are retried.

    ``PoolTimeout``, ``PoolClosed``, ``TooManyRequests`` and everything else
    propagate immediately.
    """
    return await pool.getconn()


@asynccontextmanager
async def _pooled_connection(
    pool: psycopg_pool.AsyncConnectionPool,
) -> AsyncGenerator[AsyncConnection, None]:
    """Same contract as ``pool.connection()``, with a retried acquisition.

    The connection's own context (commit on success, rollback on error) is
    applied exactly as ``AsyncConnectionPool.connection()`` does, and the
    connection always goes back to the pool.
    """
    conn = await _acquire(pool)
    try:
        async with conn:
            yield conn
    finally:
        await pool.putconn(conn)


@asynccontextmanager
async def get_connection() -> AsyncGenerator[AsyncConnection, None]:
    """Async context manager yielding a single connection from the **primary** pool.

    Usage::

        async with get_connection() as conn:
            await conn.execute("SELECT 1")

    The connection is returned to the pool automatically on exit,
    even if an exception is raised.  Acquisition (only) is retried on
    connection errors (never on PoolTimeout).
    """
    pool = get_pool()
    async with _pooled_connection(pool) as conn:
        yield conn


@asynccontextmanager
async def get_replica_connection() -> AsyncGenerator[AsyncConnection, None]:
    """Async context manager yielding a connection from the read-only replica pool.

    Any write attempted through this connection fails with SQLSTATE 25006
    (read_only_sql_transaction).  Acquisition (only) is retried on
    connection errors (never on PoolTimeout).
    """
    pool = get_replica_pool()
    async with _pooled_connection(pool) as conn:
        yield conn

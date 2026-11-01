"""
app/db/connection.py
────────────────────
Provides the application-wide psycopg3 async connection pool.

Rules (from AGENT.md):
- Driver: psycopg3 (psycopg[binary,pool]) async interface only.
- All connections must come from this pool — no module creates its own connection.
- Pool settings: min_size=2, max_size=10.
- DDL must never run with autocommit=True.
"""

import logging
from contextlib import asynccontextmanager
from typing import AsyncGenerator

import psycopg_pool
from psycopg import AsyncConnection

from app.config import settings

logger = logging.getLogger(__name__)

# Module-level pool instance; initialised by `init_pool()` at application startup.
_pool: psycopg_pool.AsyncConnectionPool | None = None


async def init_pool() -> None:
    """Create and open the async connection pool.

    Called once from the FastAPI lifespan startup hook in app/main.py.
    Subsequent calls are no-ops if the pool is already open.
    """
    global _pool

    if _pool is not None:
        logger.debug("Connection pool already initialised — skipping.")
        return

    # psycopg3's AsyncConnectionPool accepts a libpq conninfo string or DSN.
    # The POSTGRES_DSN env var uses the postgresql+psycopg:// scheme used by
    # SQLAlchemy-style tools; psycopg3 itself expects plain postgresql://.
    conninfo = settings.postgres_dsn.replace("postgresql+psycopg://", "postgresql://")

    logger.info("Initialising async connection pool (min=2, max=10).")
    _pool = psycopg_pool.AsyncConnectionPool(
        conninfo=conninfo,
        min_size=2,
        max_size=10,
        open=False,  # we open explicitly below so startup errors surface cleanly
    )
    await _pool.open()
    logger.info("Connection pool ready.")


async def close_pool() -> None:
    """Drain and close the pool gracefully.

    Called from the FastAPI lifespan shutdown hook.
    """
    global _pool

    if _pool is None:
        return

    logger.info("Closing connection pool.")
    await _pool.close()
    _pool = None
    logger.info("Connection pool closed.")


def get_pool() -> psycopg_pool.AsyncConnectionPool:
    """Return the active pool.

    Raises RuntimeError if called before init_pool() has been awaited.
    """
    if _pool is None:
        raise RuntimeError(
            "Connection pool is not initialised. "
            "Ensure init_pool() is awaited during application startup."
        )
    return _pool


@asynccontextmanager
async def get_connection() -> AsyncGenerator[AsyncConnection, None]:
    """Async context manager yielding a single connection from the pool.

    Usage::

        async with get_connection() as conn:
            await conn.execute("SELECT 1")

    The connection is returned to the pool automatically on exit,
    even if an exception is raised.
    """
    pool = get_pool()
    async with pool.connection() as conn:
        yield conn

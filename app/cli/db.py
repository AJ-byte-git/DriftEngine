"""
app/cli/db.py
─────────────
CLI-scoped async connection pool.
Separate from app/db/connection.py — never interfere with the app pool.
Pool sizing: min=1, max=3 (CLI is single-operation, not concurrent).
"""
import asyncio
import atexit
import logging
from contextlib import asynccontextmanager
from typing import AsyncGenerator

import psycopg_pool
from psycopg import AsyncConnection

from app.config import settings

logger = logging.getLogger(__name__)

# psycopg_pool logs every failed background reconnect to stderr (via logging's
# last-resort handler). Commands report connection failures themselves, so keep
# that retry noise away from the user.
logging.getLogger("psycopg.pool").setLevel(logging.CRITICAL)

_cli_pool: psycopg_pool.AsyncConnectionPool | None = None


def _conninfo() -> str:
    return settings.postgres_dsn.replace("postgresql+psycopg://", "postgresql://")


async def init_cli_pool() -> None:
    global _cli_pool
    if _cli_pool is not None:
        return
    _cli_pool = psycopg_pool.AsyncConnectionPool(
        conninfo=_conninfo(),
        min_size=1,
        max_size=3,
        open=False,
    )
    await _cli_pool.open()


async def close_cli_pool() -> None:
    global _cli_pool
    if _cli_pool is None:
        return
    await _cli_pool.close()
    _cli_pool = None


def _sync_close() -> None:
    if _cli_pool is not None:
        try:
            asyncio.run(close_cli_pool())
        except RuntimeError:
            pass  # event loop already closed on exit


atexit.register(_sync_close)


@asynccontextmanager
async def get_cli_conn() -> AsyncGenerator[AsyncConnection, None]:
    """Async context manager — yields a connection, initializing pool if needed."""
    if _cli_pool is None:
        await init_cli_pool()
    async with _cli_pool.connection() as conn:
        yield conn

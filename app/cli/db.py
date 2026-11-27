"""
app/cli/db.py
─────────────
CLI-scoped async connection pool.
Separate from app/db/connection.py — never interfere with the app pool.
Pool sizing: min=1, max=3 (CLI is single-operation, not concurrent).

The pool is READ-ONLY (master decision 31): it connects through
``settings.effective_replica_dsn`` with ``default_transaction_read_only=on``,
the same pattern as the app's replica pool, so any write attempted through
``get_cli_conn()`` fails with SQLSTATE 25006.  Write commands go over HTTP.
"""
import asyncio
import atexit
import logging
from contextlib import asynccontextmanager
from typing import AsyncGenerator

import psycopg
import psycopg_pool
from psycopg import AsyncConnection

from app.config import settings

logger = logging.getLogger(__name__)

# psycopg_pool logs every failed background reconnect to stderr (via logging's
# last-resort handler). Commands report connection failures themselves, so keep
# that retry noise away from the user.
logging.getLogger("psycopg.pool").setLevel(logging.CRITICAL)

# libpq options applied to every CLI connection: reject all writes.
_READ_ONLY_OPTIONS = "-c default_transaction_read_only=on"

# How long a command waits for a connection before reporting the database as
# unreachable (the pool's own default is 30 s — far too long for a CLI).
_ACQUIRE_TIMEOUT_S = 5.0

_cli_pool: psycopg_pool.AsyncConnectionPool | None = None


class DatabaseUnavailable(Exception):
    """The database could not be reached; the message is safe to show the user."""


def _conninfo() -> str:
    return settings.effective_replica_dsn.replace("postgresql+psycopg://", "postgresql://")


async def init_cli_pool() -> None:
    global _cli_pool
    if _cli_pool is not None:
        return
    _cli_pool = psycopg_pool.AsyncConnectionPool(
        conninfo=_conninfo(),
        min_size=1,
        max_size=3,
        kwargs={"options": _READ_ONLY_OPTIONS},
        timeout=_ACQUIRE_TIMEOUT_S,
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
    try:
        async with _cli_pool.connection() as conn:
            yield conn
    except psycopg_pool.PoolTimeout:
        # Only raised while acquiring a connection (nothing in a command body
        # raises it), so the body's own errors are never mislabelled.
        raise DatabaseUnavailable(await _connect_failure_reason()) from None


async def _connect_failure_reason() -> str:
    """One direct connect attempt: the pool only says "timed out"."""
    try:
        conn = await psycopg.AsyncConnection.connect(
            _conninfo(), connect_timeout=int(_ACQUIRE_TIMEOUT_S)
        )
    except Exception as exc:
        text = str(exc).strip().splitlines()
        return f"database unreachable: {text[0] if text else exc.__class__.__name__}"
    await conn.close()
    return f"database unreachable: no connection within {_ACQUIRE_TIMEOUT_S:g}s"

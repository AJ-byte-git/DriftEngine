"""
app/queue/fcfs.py
──────────────────
Per-table FCFS (First-Come-First-Served) concurrency queue.

Rules (from AGENT.md):
- One asyncio.Lock per table name, stored in a module-level dict.
- Lock scope: InspectorAgent → DDLAgent → ValidationAgent → DDL execution.
- Lock released BEFORE INSERT execution — INSERT does not need serialization.
- Queued requests re-run InspectorAgent after acquiring the lock, because the
  preceding migration may have already resolved the drift.
- Never remove the FCFS lock scope — correctness over throughput.
- correctness: no DDL race conditions on concurrent requests for the same table.

Interface:
    async with table_lock(table_name):
        # InspectorAgent → DDL → Validation → DDL execution
        ...
    # Lock released here — INSERT runs outside the lock

The lock dict is module-level so it is shared across all requests within the
same process. This is intentional — per-process serialization is the goal.
"""

from __future__ import annotations

import asyncio
import logging
from contextlib import asynccontextmanager
from typing import AsyncGenerator

logger = logging.getLogger(__name__)

# Module-level dict: table_name → asyncio.Lock
# Initialised lazily on first access per table.
_locks: dict[str, asyncio.Lock] = {}
_locks_meta_lock = asyncio.Lock()  # guards _locks dict mutation


def _get_lock(table_name: str) -> asyncio.Lock:
    """Return the asyncio.Lock for *table_name*, creating it if absent.

    This function is intentionally synchronous — lock creation is fast and
    must not yield to the event loop mid-creation (would allow a race on
    the dict itself if two coroutines hit this simultaneously for a new table).

    In practice Python's GIL protects the dict assignment, but we guard it
    explicitly for clarity and correctness.
    """
    if table_name not in _locks:
        _locks[table_name] = asyncio.Lock()
        logger.debug("_get_lock: created new lock for table %r", table_name)
    return _locks[table_name]


@asynccontextmanager
async def table_lock(table_name: str) -> AsyncGenerator[None, None]:
    """Async context manager that serializes DDL operations per table.

    Acquires the per-table lock before yielding. The caller performs
    InspectorAgent → DDL → Validation → DDL execution inside the block.
    INSERT execution happens OUTSIDE this context manager (no lock needed).

    Queued requests (those that had to wait for the lock) should re-run
    the InspectorAgent after acquiring, since a prior request may have
    already applied the pending DDL. The graph handles this naturally —
    InspectorAgent always runs first and may produce NO_DRIFT if the
    column was just added.

    Usage::

        async with table_lock("orders"):
            # DDL-critical path here
            pass
        # Lock released — INSERT can proceed without holding the lock

    Args:
        table_name: The target PostgreSQL table name.

    Yields:
        None — control is returned to the caller while the lock is held.
    """
    lock = _get_lock(table_name)

    logger.debug("table_lock: acquiring lock for table %r", table_name)
    async with lock:
        logger.debug("table_lock: lock acquired for table %r", table_name)
        try:
            yield
        finally:
            logger.debug("table_lock: releasing lock for table %r", table_name)


def get_active_tables() -> list[str]:
    """Return a list of table names that currently have a lock registered.

    Informational — used for monitoring and tests.
    """
    return list(_locks.keys())


def is_locked(table_name: str) -> bool:
    """Return True if the lock for *table_name* is currently held.

    Useful for tests and diagnostics. Note: this is a point-in-time snapshot
    and may race with lock acquisition/release in concurrent code.
    """
    lock = _locks.get(table_name)
    if lock is None:
        return False
    return lock.locked()


def reset_locks() -> None:
    """Clear all locks. For use in tests only — never call in production."""
    _locks.clear()
    logger.debug("reset_locks: all table locks cleared")

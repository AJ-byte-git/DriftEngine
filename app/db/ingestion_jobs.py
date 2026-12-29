"""
app/db/ingestion_jobs.py
────────────────────────
All SQL on the ``ingestion_jobs`` table (the durable record of every job).

The stream entry is authoritative for *running* a job; this table is the durable
copy of its state.  Writers never move a row out of a terminal status.
"""

from __future__ import annotations

import json
import math
from datetime import datetime
from typing import Any

from psycopg import AsyncConnection
from psycopg.rows import dict_row

from app.db.connection import get_connection, get_replica_connection

TERMINAL_STATUSES = ("SUCCESS", "FAILED", "CRASHED")

_LIST_COLUMNS = (
    "id, source_id, target_table, status, terminal_status, terminal_reason, "
    "enqueued_at, started_at, completed_at, worker_id"
)
_COLUMNS = f"{_LIST_COLUMNS}, result"


def pg_safe(value: Any) -> Any:
    """*value* with everything JSONB/TEXT cannot store replaced.

    ``json.loads`` accepts NUL characters, lone surrogates and NaN/Infinity;
    PostgreSQL rejects them.  Without this, such a payload could never be recorded.
    """
    if isinstance(value, str):
        return value.replace("\x00", "\ufffd").encode("utf-8", "replace").decode("utf-8")
    if isinstance(value, float) and not math.isfinite(value):
        return None
    if isinstance(value, dict):
        return {pg_safe(k): pg_safe(v) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return [pg_safe(v) for v in value]
    return value


def _jsonb(value: Any) -> str | None:
    return None if value is None else json.dumps(pg_safe(value), default=str)


async def insert_pending(
    job_id: str, source_id: str, target_table: str, payload: dict, enqueued_at: datetime
) -> None:
    """Record a newly enqueued job.  No-op if the worker already created the row."""
    async with get_connection() as conn:
        await conn.execute(
            """
            INSERT INTO ingestion_jobs
                (id, source_id, target_table, raw_payload, status, enqueued_at)
            VALUES (%s, %s, %s, %s::jsonb, 'PENDING', %s)
            ON CONFLICT (id) DO NOTHING
            """,
            (job_id, source_id, target_table, _jsonb(payload), enqueued_at),
        )


async def claim(
    job_id: str,
    source_id: str,
    target_table: str,
    payload: dict,
    enqueued_at: datetime,
    worker_id: str,
    started_at: datetime,
) -> bool:
    """Mark the job RUNNING, creating the row if needed.

    Returns False, changing nothing, if the job already reached a terminal status.
    """
    async with get_connection() as conn:
        cur = await conn.execute(
            """
            INSERT INTO ingestion_jobs AS j
                (id, source_id, target_table, raw_payload, status,
                 enqueued_at, started_at, worker_id)
            VALUES (%s, %s, %s, %s::jsonb, 'RUNNING', %s, %s, %s)
            ON CONFLICT (id) DO UPDATE
                SET status = 'RUNNING',
                    started_at = EXCLUDED.started_at,
                    worker_id = EXCLUDED.worker_id
                WHERE j.status <> ALL(%s)
            RETURNING id
            """,
            (job_id, source_id, target_table, _jsonb(payload), enqueued_at,
             started_at, worker_id, list(TERMINAL_STATUSES)),
        )
        return await cur.fetchone() is not None


async def mark_pending(job_id: str) -> None:
    """Back to PENDING while the job waits for its next attempt."""
    async with get_connection() as conn:
        await conn.execute(
            """
            UPDATE ingestion_jobs
               SET status = 'PENDING', started_at = NULL, worker_id = NULL
             WHERE id = %s AND status = 'RUNNING'
            """,
            (job_id,),
        )


async def finish(
    *,
    job_id: str,
    source_id: str,
    target_table: str,
    payload: dict,
    status: str,
    result: dict,
    enqueued_at: datetime,
    started_at: datetime | None,
    completed_at: datetime,
    worker_id: str,
) -> None:
    """Write the terminal state (upsert).  Repeating it changes nothing."""
    async with get_connection() as conn:
        await conn.execute(
            """
            INSERT INTO ingestion_jobs AS j
                (id, source_id, target_table, raw_payload, status, terminal_status,
                 terminal_reason, enqueued_at, started_at, completed_at, worker_id, result)
            VALUES (%s, %s, %s, %s::jsonb, %s, %s, %s, %s, %s, %s, %s, %s::jsonb)
            ON CONFLICT (id) DO UPDATE
                SET status = EXCLUDED.status,
                    terminal_status = EXCLUDED.terminal_status,
                    terminal_reason = EXCLUDED.terminal_reason,
                    started_at = EXCLUDED.started_at,
                    completed_at = EXCLUDED.completed_at,
                    worker_id = EXCLUDED.worker_id,
                    result = EXCLUDED.result
                WHERE j.status <> ALL(%s)
            """,
            (job_id, source_id, target_table, _jsonb(payload), status,
             result.get("terminal_status"), pg_safe(result.get("terminal_reason")),
             enqueued_at, started_at, completed_at, worker_id, _jsonb(result),
             list(TERMINAL_STATUSES)),
        )


async def fetch(job_id: str, *, primary: bool = False) -> dict | None:
    """The job row as a dict (read pool unless *primary*), or None."""
    pool_connection = get_connection if primary else get_replica_connection
    async with pool_connection() as conn:
        async with conn.cursor(row_factory=dict_row) as cur:
            await cur.execute(
                f"SELECT {_COLUMNS} FROM ingestion_jobs WHERE id = %s", (job_id,)
            )
            return await cur.fetchone()


async def list_page(
    conn: AsyncConnection,
    *,
    status: str | None,
    target_table: str | None,
    limit: int,
    offset: int,
) -> tuple[list[dict], int]:
    """One page of jobs, newest first, and how many jobs match the filters.

    Without `result`: a result can be large, and a page holds up to 200 of them.
    """
    filters = {
        column: value
        for column, value in (("status", status), ("target_table", target_table))
        if value is not None
    }
    # Only the column names above reach the SQL text; the values are bound.
    where = " WHERE " + " AND ".join(f"{c} = %s" for c in filters) if filters else ""
    params = list(filters.values())
    cur = await conn.execute(f"SELECT count(*) FROM ingestion_jobs{where}", params)
    total = (await cur.fetchone())[0]
    async with conn.cursor(row_factory=dict_row) as cur:
        await cur.execute(
            f"SELECT {_LIST_COLUMNS}, NULL AS result FROM ingestion_jobs{where} "
            "ORDER BY enqueued_at DESC, id DESC LIMIT %s OFFSET %s",
            [*params, limit, offset],
        )
        return await cur.fetchall(), total

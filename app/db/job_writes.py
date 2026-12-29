"""
app/db/job_writes.py
────────────────────
All SQL on ``ingestion_job_writes``: which jobs have stored their payload.

A job stores its payload once, as a row of the target table or as a dead letter.  The
marker is written in the same transaction, so the two exist together or not at all.  A
job that runs again, because its worker died before saying that it was done, finds the
marker and does not write a second time (app/workers/graph_worker.py).
"""

from __future__ import annotations

from typing import Literal

from psycopg import AsyncConnection
from psycopg.rows import dict_row

from app.db.connection import get_connection

Outcome = Literal["SUCCESS", "DLQ"]


class JobAlreadyWrittenError(Exception):
    """This job has stored its payload before.  Roll back and write nothing."""


async def record(
    job_id: str | None, outcome: Outcome, detail: str, conn: AsyncConnection
) -> None:
    """Mark *job_id* as written, in the caller's transaction.

    Without a job id (a direct call, not a queued job) there is nothing to protect.
    A concurrent run of the same job waits here until the other one commits.

    Raises:
        JobAlreadyWrittenError: the marker exists; the caller's write must not commit.
    """
    if job_id is None:
        return
    cur = await conn.execute(
        """
        INSERT INTO ingestion_job_writes (job_id, outcome, detail)
        VALUES (%s, %s, %s)
        ON CONFLICT (job_id) DO NOTHING
        RETURNING job_id
        """,
        (job_id, outcome, detail),
    )
    if await cur.fetchone() is None:
        raise JobAlreadyWrittenError(job_id)


async def fetch(job_id: str) -> dict | None:
    """``{"outcome", "detail"}`` if the job has stored its payload, else None."""
    async with get_connection() as conn:
        async with conn.cursor(row_factory=dict_row) as cur:
            await cur.execute(
                "SELECT outcome, detail FROM ingestion_job_writes WHERE job_id = %s", (job_id,)
            )
            return await cur.fetchone()

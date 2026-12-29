"""
app/inspector/presence.py
──────────────────────────
column_presence_log upserts and stale column flagging.

Rules (docs/architecture/guide.md § InspectorAgent Node):
- Updates column_presence_log only — no writes to schema_migration_log or user tables.
- Stale threshold read from app/config.settings.stale_column_threshold.
- Columns absent for >= threshold consecutive runs → status STALE_COLUMN_CANDIDATE.
- No automated column removal ever — flagging only.
- All DB access via psycopg3 parameterized queries — no f-strings with values.
"""

import logging

from psycopg import AsyncConnection

from app.config import settings
from app.inspector.catalog import ColumnDefinition

logger = logging.getLogger(__name__)


async def update_presence(
    table_name: str,
    payload_keys: set[str],
    existing_columns: list[ColumnDefinition],
    conn: AsyncConnection,
) -> None:
    """Update column_presence_log for one ingestion run.

    For each live schema column (excluding system columns):
    - If present in the payload  → upsert last_seen_at, reset absent_runs to 0,
                                    set status ACTIVE.
    - If absent from the payload → increment absent_runs; if absent_runs reaches
                                    the stale threshold set status
                                    STALE_COLUMN_CANDIDATE (never auto-drops).

    Args:
        table_name:       Target table name.
        payload_keys:     Set of keys present in this payload.
        existing_columns: Live column definitions from catalog.get_columns().
        conn:             Open psycopg3 AsyncConnection from the pool.
    """
    system_columns = {"id", "ingested_at"}
    threshold = settings.stale_column_threshold

    async with conn.transaction():
        for col in existing_columns:
            if col.column_name in system_columns:
                continue

            present = col.column_name in payload_keys

            if present:
                await _mark_present(table_name, col.column_name, conn)
            else:
                await _mark_absent(table_name, col.column_name, threshold, conn)


async def _mark_present(
    table_name: str,
    column_name: str,
    conn: AsyncConnection,
) -> None:
    """Upsert a presence record — column seen in this payload run."""
    await conn.execute(
        """
        INSERT INTO column_presence_log
            (table_name, column_name, first_seen_at, last_seen_at, absent_runs, status)
        VALUES
            (%s, %s, CURRENT_TIMESTAMP, CURRENT_TIMESTAMP, 0, 'ACTIVE')
        ON CONFLICT (table_name, column_name)
        DO UPDATE SET
            last_seen_at = CURRENT_TIMESTAMP,
            absent_runs  = 0,
            status       = 'ACTIVE'
        """,
        (table_name, column_name),
    )


async def _mark_absent(
    table_name: str,
    column_name: str,
    threshold: int,
    conn: AsyncConnection,
) -> None:
    """Increment absent_runs; flag as STALE_COLUMN_CANDIDATE when threshold is crossed."""
    # Upsert: if no row yet, create one already in absent state.
    await conn.execute(
        """
        INSERT INTO column_presence_log
            (table_name, column_name, first_seen_at, last_seen_at, absent_runs, status)
        VALUES
            (%s, %s, CURRENT_TIMESTAMP, CURRENT_TIMESTAMP, 1, 'ACTIVE')
        ON CONFLICT (table_name, column_name)
        DO UPDATE SET
            absent_runs = column_presence_log.absent_runs + 1,
            status = CASE
                WHEN column_presence_log.absent_runs + 1 >= %s
                THEN 'STALE_COLUMN_CANDIDATE'
                ELSE column_presence_log.status
            END
        """,
        (table_name, column_name, threshold),
    )

    # Log when a column crosses the stale threshold so operators can review.
    cur = await conn.execute(
        """
        SELECT absent_runs, status
        FROM column_presence_log
        WHERE table_name  = %s
          AND column_name = %s
        """,
        (table_name, column_name),
    )
    row = await cur.fetchone()
    if row and row[1] == "STALE_COLUMN_CANDIDATE":
        logger.warning(
            "Stale column candidate: %s.%s absent for %d consecutive runs",
            table_name,
            column_name,
            row[0],
        )


async def get_stale_columns(table_name: str, conn: AsyncConnection) -> list[str]:
    """Return column names flagged as STALE_COLUMN_CANDIDATE for *table_name*."""
    cur = await conn.execute(
        """
        SELECT column_name
        FROM column_presence_log
        WHERE table_name = %s
          AND status     = 'STALE_COLUMN_CANDIDATE'
        ORDER BY column_name
        """,
        (table_name,),
    )
    rows = await cur.fetchall()
    return [row[0] for row in rows]

"""
app/inspector/catalog.py
─────────────────────────
Live schema queries and user-table bootstrap.

Rules (docs/architecture/guide.md § InspectorAgent Node):
- Query ONLY information_schema.columns and information_schema.tables — never pg_catalog.
- Table bootstrap uses CREATE TABLE IF NOT EXISTS — never routed through ValidationAgent.
- All DB access via the pool from app/db/connection.py — no module-level connections.
- All queries use %s parameterized placeholders — never f-strings with payload values.
"""

import logging
from dataclasses import dataclass

from psycopg import AsyncConnection

from app.db.connection import execute_single
from app.db.identifiers import IDENTIFIER_RULE, check_target_table, is_safe_identifier

logger = logging.getLogger(__name__)


@dataclass
class ColumnDefinition:
    """Represents a single column as returned by information_schema.columns."""

    column_name: str
    data_type: str          # e.g. "text", "bigint", "jsonb", "integer"
    ordinal_position: int
    is_nullable: str        # "YES" | "NO"
    udt_name: str           # underlying type name (e.g. "int4", "varchar")

    # Limits of the type; None if it has none.
    character_maximum_length: int | None = None     # varchar(n), char(n)
    numeric_precision: int | None = None            # numeric(p, s)
    numeric_scale: int | None = None
    datetime_precision: int | None = None           # fraction digits of a time type


async def table_exists(table_name: str, conn: AsyncConnection) -> bool:
    """Return True if *table_name* exists in the public schema."""
    cur = await conn.execute(
        """
        SELECT 1
        FROM information_schema.tables
        WHERE table_schema = 'public'
          AND table_name   = %s
        LIMIT 1
        """,
        (table_name,),
    )
    row = await cur.fetchone()
    return row is not None


async def get_columns(table_name: str, conn: AsyncConnection) -> list[ColumnDefinition]:
    """Return all columns for *table_name* ordered by ordinal_position."""
    cur = await conn.execute(
        """
        SELECT column_name,
               data_type,
               ordinal_position,
               is_nullable,
               udt_name,
               character_maximum_length,
               numeric_precision,
               numeric_scale,
               datetime_precision
        FROM information_schema.columns
        WHERE table_schema = 'public'
          AND table_name   = %s
        ORDER BY ordinal_position
        """,
        (table_name,),
    )
    rows = await cur.fetchall()
    return [
        ColumnDefinition(
            column_name=row[0],
            data_type=row[1],
            ordinal_position=row[2],
            is_nullable=row[3],
            udt_name=row[4],
            character_maximum_length=row[5],
            numeric_precision=row[6],
            numeric_scale=row[7],
            datetime_precision=row[8],
        )
        for row in rows
    ]


async def bootstrap_user_table(table_name: str, conn: AsyncConnection) -> None:
    """Create *table_name* with the standard scaffold if it does not exist.

    Bootstrap schema:
        id          BIGSERIAL PRIMARY KEY
        ingested_at TIMESTAMPTZ DEFAULT CURRENT_TIMESTAMP

    Uses CREATE TABLE IF NOT EXISTS — safe to call on every request.
    Not routed through ValidationAgent — this is a system bootstrap operation.
    """
    logger.info("Bootstrapping user table: %s", table_name)

    # Table names cannot be parameterised in DDL, so the name is checked before it is
    # interpolated: identifier characters only, lower-case, not a system table.
    _validate_identifier(table_name)
    check_target_table(table_name)

    ddl = f"""
        CREATE TABLE IF NOT EXISTS {table_name} (
            id          BIGSERIAL    PRIMARY KEY,
            ingested_at TIMESTAMPTZ  NOT NULL DEFAULT CURRENT_TIMESTAMP
        )
    """
    async with conn.transaction():
        await execute_single(conn, ddl)

    logger.info("User table ready: %s", table_name)


def _validate_identifier(name: str) -> None:
    """Raise ValueError if *name* contains characters unsafe for a SQL identifier.

    Permits letters, digits, and underscores only, at most 63 characters (PostgreSQL
    silently cuts longer names).
    """
    if not is_safe_identifier(name):
        raise ValueError(
            f"Table name {name!r:.100} is not safe for use as an unquoted SQL "
            f"identifier: it must match {IDENTIFIER_RULE}."
        )

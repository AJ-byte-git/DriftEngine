"""
app/inspector/catalog.py
─────────────────────────
Live schema queries and user-table bootstrap.

Rules (from AGENT.md):
- Query ONLY information_schema.columns and information_schema.tables — never pg_catalog.
- Table bootstrap uses CREATE TABLE IF NOT EXISTS — never routed through ValidationAgent.
- All DB access via the pool from app/db/connection.py — no module-level connections.
- All queries use %s parameterized placeholders — never f-strings with payload values.
"""

import logging
from dataclasses import dataclass

from psycopg import AsyncConnection

logger = logging.getLogger(__name__)


@dataclass
class ColumnDefinition:
    """Represents a single column as returned by information_schema.columns."""

    column_name: str
    data_type: str          # e.g. "text", "bigint", "jsonb", "integer"
    ordinal_position: int
    is_nullable: str        # "YES" | "NO"
    udt_name: str           # underlying type name (e.g. "int4", "varchar")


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
               udt_name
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

    # Table names cannot be parameterised in DDL; we validate the name is
    # safe (identifier-only characters) before interpolating.
    _validate_identifier(table_name)

    ddl = f"""
        CREATE TABLE IF NOT EXISTS {table_name} (
            id          BIGSERIAL    PRIMARY KEY,
            ingested_at TIMESTAMPTZ  NOT NULL DEFAULT CURRENT_TIMESTAMP
        )
    """
    async with conn.transaction():
        await conn.execute(ddl)

    logger.info("User table ready: %s", table_name)


def _validate_identifier(name: str) -> None:
    """Raise ValueError if *name* contains characters unsafe for a SQL identifier.

    Permits letters, digits, and underscores only — consistent with standard
    PostgreSQL unquoted identifier rules.

    Uses ``fullmatch``: a ``re.match(r"^...$")`` check also accepts a trailing
    newline (``$`` matches just before a final newline character), so a name
    ending in a newline would pass.
    """
    import re
    if not isinstance(name, str) or not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", name):
        raise ValueError(
            f"Table name {name!r} contains characters that are not safe for "
            "use as an unquoted SQL identifier."
        )

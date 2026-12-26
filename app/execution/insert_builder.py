"""
app/execution/insert_builder.py
────────────────────────────────
Explicit column-mapped INSERT construction.

Rules (from AGENT.md ## INSERT Construction Contract):
- ALWAYS re-query information_schema.columns after any DDL commit — never snapshot.
- Order columns by ordinal_position.
- Exclude id, ingested_at from the INSERT column list.
- Use %s positional parameters.
- Return InsertStatement(sql, bound_values) as a matched pair.
- Bind None for schema columns absent from the payload.
- Never string-interpolate payload values into SQL.
- Never use SELECT *, json_populate_record, or row_to_json.
- Table and column names are interpolated unquoted, so only canonical identifiers
  (app/db/identifiers.py) are ever used.
- Never split sql and bound_values — they are always passed and used together.

Correct example:
    InsertStatement(
        sql="INSERT INTO orders (order_id, amount) VALUES (%s, %s)",
        bound_values=[1002, 49.99]
    )
"""

from __future__ import annotations

import logging
from dataclasses import dataclass

from psycopg import AsyncConnection

from app.db.identifiers import check_target_table, is_canonical_identifier

logger = logging.getLogger(__name__)

# System columns that are never included in the INSERT column list.
_SYSTEM_COLUMNS = frozenset({"id", "ingested_at"})


# ── Output dataclass ──────────────────────────────────────────────────────────

@dataclass
class InsertStatement:
    """A matched (sql, bound_values) pair for a parameterized INSERT.

    sql and bound_values MUST always be kept together and passed to
    query_runner.execute_insert() as a unit — never use one without the other.
    """
    sql: str
    bound_values: list


# ── Builder ───────────────────────────────────────────────────────────────────

async def build_insert(
    table_name: str,
    payload: dict,
    conn: AsyncConnection,
) -> InsertStatement:
    """Build an explicit column-mapped INSERT for *table_name* against *payload*.

    Re-queries information_schema.columns for the current schema — always fresh,
    never cached. This must be called AFTER any pending DDL has committed.

    Steps:
      1. Query information_schema.columns ordered by ordinal_position.
      2. Exclude id and ingested_at.
      3. For each schema column: bind payload[col] if present, else bind None.
      4. Construct INSERT with %s positional parameters.
      5. Return InsertStatement(sql, bound_values).

    Args:
        table_name: Target PostgreSQL table name.
        payload:    Incoming JSON payload dict.
        conn:       Open psycopg3 AsyncConnection — queried fresh.

    Returns:
        InsertStatement with sql and bound_values as a matched pair.

    Raises:
        ValueError: *table_name* or a payload key is not usable as an identifier, or
        there is no column to insert.
    """
    check_target_table(table_name)
    # Fresh schema query — never cached.
    # Also fetch is_nullable and column_default so we can skip NOT NULL columns
    # that have a DB default when the payload doesn't provide them.
    # Binding NULL on a NOT NULL column violates the constraint — the DB default
    # should fire instead by simply omitting that column from the INSERT.
    cur = await conn.execute(
        """
        SELECT column_name, ordinal_position, is_nullable, column_default
        FROM information_schema.columns
        WHERE table_schema = 'public'
          AND table_name   = %s
          AND column_name  NOT IN ('id', 'ingested_at')
        ORDER BY ordinal_position
        """,
        (table_name,),
    )
    rows = await cur.fetchall()

    if not rows:
        logger.warning(
            "build_insert: no non-system columns found for %s — "
            "falling back to payload keys",
            table_name,
        )
        columns = [k for k in payload.keys() if k not in _SYSTEM_COLUMNS]
        for key in columns:
            if not is_canonical_identifier(key):
                raise ValueError(f"build_insert: {key!r:.100} is not a usable column name")
    else:
        columns = []
        for row in rows:
            col_name    = row[0]
            is_nullable = row[2]   # "YES" | "NO"
            col_default = row[3]   # e.g. "false", "0", None

            if not is_canonical_identifier(col_name):
                # A quoted column made outside DriftEngine ("userName").  No payload key
                # can match it and it cannot be named unquoted: leave it to its default.
                logger.debug("build_insert: skipping column %r (not canonical)", col_name)
            elif col_name in payload:
                # Payload explicitly provides this column — always include it.
                columns.append(col_name)
            elif is_nullable == "NO" and col_default is not None:
                # NOT NULL with a DB default and absent from payload — omit it
                # so the DB default fires. Binding NULL here would violate the
                # NOT NULL constraint.
                logger.debug(
                    "build_insert: skipping NOT NULL+DEFAULT column %r (absent from payload, DB default will fire)",
                    col_name,
                )
            else:
                # Nullable column absent from payload — bind NULL explicitly.
                columns.append(col_name)

    if not columns:
        raise ValueError(
            f"build_insert: no columns available for INSERT into {table_name!r}"
        )

    # Build bound_values — None for columns absent from payload.
    # JSON-serialize dict/list values for JSONB columns (psycopg3 requires
    # explicit serialization — it does not auto-adapt Python dicts to JSONB).
    import json as _json  # noqa: PLC0415
    bound_values = [
        _json.dumps(payload.get(col)) if isinstance(payload.get(col), (dict, list))
        else payload.get(col)
        for col in columns
    ]

    # Construct the INSERT SQL with positional %s placeholders.
    col_list = ", ".join(columns)
    placeholders = ", ".join(["%s"] * len(columns))
    sql = f"INSERT INTO {table_name} ({col_list}) VALUES ({placeholders}) RETURNING id"

    logger.debug(
        "build_insert: table=%s columns=%d bound_values=%s",
        table_name, len(columns),
        [f"{c}={'NULL' if v is None else '...'}" for c, v in zip(columns, bound_values)],
    )

    return InsertStatement(sql=sql, bound_values=bound_values)

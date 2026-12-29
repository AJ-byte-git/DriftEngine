"""
app/execution/verified_insert.py
────────────────────────────────
Run an INSERT and keep the row only if it holds every payload value.

PostgreSQL accepts a value it cannot hold exactly: 1.2345678 into NUMERIC(18,4) is
rounded, and a rewritten statement can store NULL or something else in place of a
value.  So the row is read back inside the savepoint of the INSERT and rolled back
unless each non-null payload value is in the column named after its key.

Used for the first INSERT (execution_node) and for a healed one (healing loop).
"""

from __future__ import annotations

import json
import logging
from datetime import date, datetime, time
from decimal import Decimal
from uuid import UUID

import psycopg
from psycopg import AsyncConnection, sql
from psycopg.rows import dict_row

from app.db import job_writes
from app.execution.insert_builder import InsertStatement
from app.execution.query_runner import InsertExecutionError, execute_insert
from app.inspector.column_fit import BOOLEAN_TEXT, has_sub_microseconds

logger = logging.getLogger(__name__)


class ValueNotKeptError(InsertExecutionError):
    """The INSERT ran, but the row did not hold the payload.  It has been rolled back."""

    def __init__(self, message: str, last_sql: str) -> None:
        super().__init__(message=message, pg_error_message=message)
        self.last_sql = last_sql


# Type OID of char(n), which PostgreSQL pads with spaces.
_BPCHAR_OID = 1042


async def execute_verified_insert(
    stmt: InsertStatement, table_name: str, payload: dict, conn: AsyncConnection,
    job_id: str | None = None,
) -> int:
    """Run *stmt* and return the new row id, if the row holds every payload value.

    The row and the marker that *job_id* has stored its payload are kept together.

    Raises:
        JobAlreadyWrittenError: an earlier run of the job stored it; the row is rolled back.
        ValueNotKeptError: a value was not stored exactly; the row is rolled back.
        InsertExecutionError: the INSERT failed, or the row could not be read.
    """
    async with conn.transaction():
        row_id = await execute_insert(stmt, conn)
        lost = await _values_not_stored(table_name, row_id, payload, conn, stmt.sql)
        if lost:
            message = (
                "The INSERT did not store the payload value of column(s) exactly: "
                f"{', '.join(lost)}"
            )
            logger.warning("execute_verified_insert: rolling back id=%s — %s", row_id, message)
            raise ValueNotKeptError(message, stmt.sql)
        try:
            await job_writes.record(job_id, "SUCCESS", str(row_id), conn)
        except psycopg.Error as exc:
            message = f"Could not record that the job was written: {type(exc).__name__}"
            raise InsertExecutionError(message=message, pg_error_message=message) from exc
    return row_id


async def _values_not_stored(
    table_name: str, row_id: int, payload: dict, conn: AsyncConnection, statement: str
) -> list[str]:
    """The payload keys whose non-null value row *row_id* does not hold."""
    expected = {key: value for key, value in payload.items() if value is not None}
    query = sql.SQL("SELECT * FROM {} WHERE id = %s").format(
        sql.Identifier("public", table_name)
    )
    try:
        async with conn.cursor(row_factory=dict_row) as cur:
            # Not prepared: after ADD COLUMN, a prepared SELECT * fails on this
            # pooled connection ("cached plan must not change result type").
            await cur.execute(query, (row_id,), prepare=False)
            rows = await cur.fetchall()
            padded = {c.name for c in cur.description if c.type_code == _BPCHAR_OID}
    except psycopg.DataError as exc:        # e.g. a timestamp Python cannot represent
        message = f"The stored row cannot be compared with the payload: {type(exc).__name__}"
        raise ValueNotKeptError(message, statement) from exc
    except psycopg.Error as exc:
        message = f"Could not read the inserted row back: {type(exc).__name__}"
        raise InsertExecutionError(message=message, pg_error_message=message) from exc

    if len(rows) != 1:                      # cannot tell which row is ours
        return sorted(expected)
    stored = dict(rows[0])
    for key in padded & expected.keys():    # char(n): trailing spaces mean nothing
        for row in (stored, expected):
            if isinstance(row[key], str):
                row[key] = row[key].rstrip(" ")
    return sorted(k for k, v in expected.items() if not _same_value(v, stored.get(k)))


def _same_value(sent: object, stored: object) -> bool:
    """True if the column value *stored* is the JSON value *sent*, with nothing lost.

    The column may have another type (a string cast to a number or a timestamp), so
    *sent* is read as that type.  Anything that cannot be shown equal is not equal.
    """
    if stored is None:
        return False
    try:
        if isinstance(sent, (dict, list)):
            return _same_json(sent, json.loads(stored) if isinstance(stored, str) else stored)
        if isinstance(sent, bool):
            if isinstance(stored, str):
                return stored.lower() in BOOLEAN_TEXT[sent]
            return stored == sent
        if isinstance(sent, (int, float)):
            if isinstance(stored, datetime):        # to_timestamp(epoch seconds)
                return stored.tzinfo is not None and stored.timestamp() == sent
            if isinstance(stored, str):
                stored = Decimal(stored)
            return _same_number(sent, stored)
        return _same_as_text(str(sent), stored)
    except (ValueError, TypeError, ArithmeticError):
        return False


def _same_as_text(sent: str, stored: object) -> bool:
    """``_same_value`` for a payload string."""
    text = sent.strip()
    if isinstance(stored, str):
        return stored == sent
    if isinstance(stored, bool):
        return text.lower() in BOOLEAN_TEXT[stored]
    if isinstance(stored, (int, float, Decimal)):
        return _same_number(Decimal(text), stored)
    if isinstance(stored, (datetime, time)) and has_sub_microseconds(text):
        return False                        # rounded away; fromisoformat() cuts it too
    if isinstance(stored, datetime):
        if text.endswith("z"):              # PostgreSQL reads it, fromisoformat() does not
            text = text[:-1] + "Z"
        parsed = datetime.fromisoformat(text)
        if stored.tzinfo is None:           # the column drops the offset: only UTC is safe
            if parsed.utcoffset():
                return False
            return parsed.replace(tzinfo=None) == stored
        return parsed.replace(tzinfo=parsed.tzinfo or stored.tzinfo) == stored
    if isinstance(stored, date):
        return date.fromisoformat(text) == stored       # rejects a time of day
    if isinstance(stored, time):
        return time.fromisoformat(text) == stored
    if isinstance(stored, UUID):
        return UUID(text) == stored
    if isinstance(stored, (dict, list)):
        return _same_json(json.loads(sent, object_pairs_hook=_no_duplicates), stored)
    return str(stored) == sent


def _no_duplicates(pairs: list[tuple[str, object]]) -> dict:
    """jsonb keeps one value per key, so JSON text with a repeated key is not kept."""
    obj = dict(pairs)
    if len(obj) != len(pairs):
        raise ValueError("duplicate key")
    return obj


def _same_number(sent: object, stored: object) -> bool:
    """Exact equality: ``repr`` keeps every digit of a float."""
    a, b = (
        Decimal(repr(n)) if isinstance(n, float) else Decimal(n) for n in (sent, stored)
    )
    return a == b or (a.is_nan() and b.is_nan())


def _same_json(sent: object, stored: object) -> bool:
    """``==`` for JSON values, except that ``true`` is not ``1``."""
    if isinstance(sent, dict):
        return (
            isinstance(stored, dict) and sent.keys() == stored.keys()
            and all(_same_json(v, stored[k]) for k, v in sent.items())
        )
    if isinstance(sent, list):
        return (
            isinstance(stored, list) and len(sent) == len(stored)
            and all(map(_same_json, sent, stored))
        )
    if isinstance(sent, bool) or isinstance(stored, bool):
        return sent is stored
    if isinstance(sent, (int, float)) and isinstance(stored, (int, float)):
        return _same_number(sent, stored)
    return sent == stored

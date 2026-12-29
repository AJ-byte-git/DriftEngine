"""
app/execution/query_runner.py
──────────────────────────────
Parameterized INSERT execution.

Rules (docs/architecture/guide.md § ExecutionAgent Node):
- Execute with parameterized bound_values — never string-interpolated values.
- On success: return inserted row id.
- On exception: raise InsertExecutionError with pg_error_message and pg_traceback.
- sql and bound_values are always the matched pair from InsertStatement.
- The statement is checked again here (one plain INSERT) and sent through
  execute_single: healing passes LLM-written SQL to this function.
- Each attempt runs in its own savepoint (H1): a failed INSERT never leaves the
  connection's transaction aborted.
"""

from __future__ import annotations

import logging
import traceback as tb_module
from decimal import Decimal

from psycopg import AsyncConnection

from app.db.connection import execute_single
from app.execution.insert_builder import InsertStatement
from app.validation.allowlist import check_insert

logger = logging.getLogger(__name__)


# ── Custom error ──────────────────────────────────────────────────────────────

class InsertExecutionError(Exception):
    """Raised when INSERT execution fails. Caught by healing_node.py."""

    def __init__(self, message: str, pg_error_message: str | None = None,
                 pg_traceback: str | None = None,
                 pg_error_code: str | None = None):
        super().__init__(message)
        self.message = message
        self.pg_error_message = pg_error_message
        self.pg_traceback = pg_traceback
        # PostgreSQL error code (e.g. "23505" for unique violation).
        self.pg_error_code = pg_error_code


# ── Execution ─────────────────────────────────────────────────────────────────

async def execute_insert(
    stmt: InsertStatement,
    conn: AsyncConnection,
) -> int:
    """Execute a parameterized INSERT and return the new row id.

    Uses stmt.sql and stmt.bound_values as the matched pair from InsertStatement.
    Never string-interpolates values.

    Args:
        stmt: InsertStatement from insert_builder.build_insert().
        conn: Open psycopg3 AsyncConnection from the pool.

    Returns:
        The id of the newly inserted row (from RETURNING id clause).

    Raises:
        InsertExecutionError: On any execution failure, with pg_error_message
        and pg_traceback attached for HealingAgent use.
    """
    logger.debug("execute_insert: sql=%s", stmt.sql)

    allowed = check_insert(stmt.sql)
    if not allowed.passed:
        logger.error("execute_insert: refused %r: %s", stmt.sql, allowed.failure_reason)
        message = f"INSERT refused: {allowed.failure_reason}"
        raise InsertExecutionError(message=message, pg_error_message=message)

    try:
        # Savepoint per attempt (H1): inside the connection's open transaction
        # conn.transaction() is a SAVEPOINT, so a failed INSERT rolls back only
        # this attempt.  The transaction is not left aborted, and the caller can
        # still write the DLQ row on this same connection.  Work done earlier in
        # the transaction is untouched.
        async with conn.transaction():
            # As float8, a value going into a numeric column is cut to 15 digits.
            # (".0" is dropped so that 299.0 is still stored as 299, as float8 was.)
            params = [
                Decimal(repr(v).removesuffix(".0")) if isinstance(v, float) else v
                for v in stmt.bound_values
            ]
            cur = await execute_single(conn, stmt.sql, params)
            row = await cur.fetchone()

            if row is None:
                raise InsertExecutionError(
                    message="INSERT returned no row (RETURNING id yielded no result)",
                    pg_error_message="No row returned from INSERT",
                    pg_traceback=None,
                )

        inserted_id = row[0]
        logger.info("execute_insert: success — inserted id=%s", inserted_id)
        return inserted_id

    except InsertExecutionError:
        raise  # already typed — re-raise as-is

    except Exception as exc:
        formatted_tb = tb_module.format_exc()
        pg_error_message = str(exc)

        # Extract PostgreSQL error code if available (psycopg3 exposes it via pgconn).
        pg_error_code: str | None = None
        if hasattr(exc, "pgconn") and exc.pgconn is not None:
            pg_error_code = exc.pgconn.error_field(b"C")
        elif hasattr(exc, "diag") and exc.diag is not None:
            pg_error_code = getattr(exc.diag, "sqlstate", None)

        logger.error(
            "execute_insert: failed (code=%s) — %s\n%s",
            pg_error_code, pg_error_message, formatted_tb,
        )

        raise InsertExecutionError(
            message=f"INSERT execution failed: {exc}",
            pg_error_message=pg_error_message,
            pg_traceback=formatted_tb,
            pg_error_code=pg_error_code,
        ) from exc

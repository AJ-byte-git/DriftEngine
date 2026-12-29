"""
app/execution/ddl_runner.py
────────────────────────────
Transactional DDL execution and schema_migration_log writes.

Rules (docs/architecture/guide.md § ExecutionAgent Node):
- Wrap DDL in BEGIN; ... COMMIT; — explicit transaction, never autocommit=True.
- On success: write to schema_migration_log including semantic_note and rag_context_used.
- On exception: ROLLBACK, raise DDLExecutionError.
- A proposal with requires_human_review (TYPE_CONFLICT) is not executed for a payload:
  run_ddl refuses it, record_for_review only logs it as PENDING_REVIEW.  review_proposal
  executes it once a person has approved it.
- The table is locked before a type change is checked, so the type that was checked is the
  type that is changed: the worker and an approval (API process) can meet on one table.
- Only this module writes to schema_migration_log.
- All DB access via parameterized queries — no f-strings with payload values.
- The DDL is checked again here (one permitted statement, for the proposal's table and
  column, and no type change that could alter a value) and sent through execute_single,
  so nothing depends on the caller having validated it.
"""

from __future__ import annotations

import json
import logging
import time
from dataclasses import dataclass

import psycopg
from psycopg import AsyncConnection, errors, sql

from app.agent.rule_engine import DDLProposal
from app.db.connection import execute_single
from app.inspector.catalog import get_columns
from app.inspector.column_fit import column_holds
from app.validation.allowlist import check_ddl_target
from app.validation.type_change import column_after, lossy_type_change

logger = logging.getLogger(__name__)

# Limits of one review.  With the pool wait in the route (5 s) they stay below the 30 s
# after which the CLI stops waiting for an answer.
REVIEW_LOCK_TIMEOUT_S = 5.0
REVIEW_TIMEOUT_S = 20.0         # the whole transaction, enforced on its DDL


# ── Custom error ──────────────────────────────────────────────────────────────

class DDLExecutionError(Exception):
    """Raised when DDL execution fails. Caught by execution_node.py."""

    def __init__(self, message: str, pg_error_message: str | None = None,
                 pg_traceback: str | None = None):
        super().__init__(message)
        self.message = message
        self.pg_error_message = pg_error_message
        self.pg_traceback = pg_traceback


class ReviewRefusedError(Exception):
    """The review cannot be done; nothing was changed.

    The message goes to the client: it never holds a payload value, a driver message or
    anything else written by the LLM.
    """


class MigrationNotFoundError(Exception):
    """There is no schema_migration_log row with this id."""


# ── schema_migration_log ──────────────────────────────────────────────────────

async def _write_log(
    proposal: DDLProposal,
    payload: dict,
    semantic_note: str | None,
    status: str,
    conn: AsyncConnection,
) -> None:
    await conn.execute(
        """
        INSERT INTO schema_migration_log
            (table_name, ddl_statement, drift_type, triggered_by_payload,
             llm_generated, semantic_note, rag_context_used, status, column_name)
        VALUES
            (%s, %s, %s, %s, %s, %s, %s, %s, %s)
        """,
        (
            proposal.target_table,
            proposal.ddl_statement,
            proposal.drift_type_label,
            json.dumps(payload),
            proposal.llm_generated,
            semantic_note,
            json.dumps(proposal.rag_context_used) if proposal.rag_context_used else None,
            status,
            proposal.column_name,
        ),
    )


async def reviewed_columns(
    table_name: str, conn: AsyncConnection
) -> tuple[set[str], set[str]]:
    """(pending, rejected) columns of *table_name*: a proposal waits for review / was rejected.

    Only proposals that were never executed count: they have a column_name, and only an LLM
    type change (LLM_GENERATED) is rejected without having run.
    """
    cur = await conn.execute(
        """
        SELECT DISTINCT column_name, status FROM schema_migration_log
        WHERE table_name = %s AND column_name IS NOT NULL
          AND (status = 'PENDING_REVIEW'
               OR (status = 'ROLLED_BACK' AND drift_type = 'LLM_GENERATED'))
        """,
        (table_name,),
    )
    rows = await cur.fetchall()
    return (
        {column for column, status in rows if status == "PENDING_REVIEW"},
        {column for column, status in rows if status == "ROLLED_BACK"},
    )


async def record_for_review(
    proposals: list[DDLProposal],
    payload: dict,
    semantic_note: str | None,
    conn: AsyncConnection,
) -> None:
    """Log validated *proposals* as PENDING_REVIEW, all or none.  Executes no DDL."""
    async with conn.transaction():
        for proposal in proposals:
            await _write_log(proposal, payload, semantic_note, "PENDING_REVIEW", conn)
            logger.info(
                "record_for_review: %s.%s — not executed: %s",
                proposal.target_table, proposal.column_name, proposal.ddl_statement,
            )


async def _lock_table(table_name: str, conn: AsyncConnection) -> None:
    """Take the lock ALTER TABLE needs, until the end of the transaction."""
    await conn.execute(
        sql.SQL("LOCK TABLE {} IN ACCESS EXCLUSIVE MODE").format(
            sql.Identifier("public", table_name)
        )
    )


# ── DDL execution ─────────────────────────────────────────────────────────────

async def run_ddl(
    proposal: DDLProposal,
    payload: dict,
    semantic_note: str | None,
    conn: AsyncConnection,
) -> None:
    """Execute a single DDL statement inside an explicit transaction.

    On success: writes an audit row to schema_migration_log.
    On failure: rolls back and raises DDLExecutionError.

    Args:
        proposal:      The validated DDLProposal to execute.
        payload:       The triggering payload (stored in log for audit).
        semantic_note: Cross-table hints or Layer 1 override notes from SemanticContext.
        conn:          Open psycopg3 AsyncConnection from the pool.

    Raises:
        DDLExecutionError: If the proposal still needs a review, or DDL execution or the
                           log write fails.
    """
    ddl = proposal.ddl_statement
    if proposal.requires_human_review:
        logger.error("run_ddl: refused DDL %r: it needs a human review", ddl)
        message = "DDL refused: the proposal needs a human review"
        raise DDLExecutionError(message=message, pg_error_message=message)
    allowed = check_ddl_target(ddl, proposal.target_table, proposal.column_name)
    if not allowed.passed:
        logger.error("run_ddl: refused DDL %r: %s", ddl, allowed.failure_reason)
        message = f"DDL refused: {allowed.failure_reason}"
        raise DDLExecutionError(message=message, pg_error_message=message)
    logger.info("run_ddl: executing DDL: %s", ddl)

    try:
        async with conn.transaction():
            # Before the check: an approved type change may be committing right now, and
            # this DDL, checked against the old type, could then cut values of the new one.
            await _lock_table(proposal.target_table, conn)
            reason = await lossy_type_change(ddl, conn)
            if reason is not None:
                logger.error("run_ddl: refused DDL %r: %s", ddl, reason)
                message = f"DDL refused: {reason}"
                raise DDLExecutionError(message=message, pg_error_message=message)

            # Execute the validated DDL statement.
            await execute_single(conn, ddl)

            await _write_log(proposal, payload, semantic_note, "APPLIED", conn)

        logger.info(
            "run_ddl: success — %s.%s drift_type=%s",
            proposal.target_table, proposal.column_name, proposal.drift_type_label,
        )

    except DDLExecutionError:
        raise  # already typed — re-raise as-is
    except Exception as exc:
        import traceback  # noqa: PLC0415
        tb = traceback.format_exc()
        logger.error("run_ddl: failed — %s\n%s", exc, tb)
        raise DDLExecutionError(
            message=f"DDL execution failed: {exc}",
            pg_error_message=str(exc),
            pg_traceback=tb,
        ) from exc


async def run_all_ddl(
    proposals: list[DDLProposal],
    payload: dict,
    semantic_note: str | None,
    conn: AsyncConnection,
) -> None:
    """Execute all DDLProposals in sequence.

    Each proposal runs in its own transaction. If any fails, subsequent
    proposals are skipped and the error is re-raised to the caller.

    Args:
        proposals:     List of validated DDLProposals.
        payload:       Triggering payload for audit log.
        semantic_note: Aggregated semantic note for all proposals.
        conn:          Open psycopg3 AsyncConnection.

    Raises:
        DDLExecutionError: On the first failing proposal.
    """
    for proposal in proposals:
        await run_ddl(proposal, payload, semantic_note, conn)


# ── Review ────────────────────────────────────────────────────────────────────

@dataclass
class Review:
    """What review_proposal did."""
    status: str
    reviewed_by: str
    table_name: str
    executed: bool      # True if this review ran the DDL


def is_approvable(ddl: str, table_name: str, column_name: str | None) -> bool:
    """Can approving this pending row be attempted?

    Without a column_name the DDL had already run, so only the log row changes.  Otherwise
    it must be a type change of that column: older versions also proposed ADD COLUMN.
    """
    return column_name is None or check_ddl_target(
        ddl, table_name, column_name, type_change_only=True
    ).passed


async def review_proposal(
    migration_id: int, *, approve: bool, reviewer: str, conn: AsyncConnection
) -> Review:
    """Approve or reject a PENDING_REVIEW row, in one transaction.

    Approving a proposal that was never executed (column_name is set) executes it.  Its
    DDL and the log row are committed together or not at all.

    Raises:
        MigrationNotFoundError: no such row.
        ReviewRefusedError: not waiting for review, or the change must not run.
        psycopg.OperationalError: a lock or statement timeout, or no database.
    """
    deadline = time.monotonic() + REVIEW_TIMEOUT_S
    async with conn.transaction():
        await _set_timeouts(REVIEW_TIMEOUT_S, conn)
        try:
            # NOWAIT: whoever holds the row is reviewing it, so waiting gains nothing.
            cur = await conn.execute(
                """
                SELECT status, table_name, column_name, ddl_statement, triggered_by_payload
                FROM schema_migration_log WHERE id = %s
                FOR UPDATE NOWAIT
                """,
                (migration_id,),
            )
        except errors.LockNotAvailable as exc:
            raise ReviewRefusedError(
                f"Migration {migration_id} is being reviewed by someone else right now."
            ) from exc
        row = await cur.fetchone()
        if row is None:
            raise MigrationNotFoundError(migration_id)
        status, table_name, column_name, ddl, payload = row
        if status != "PENDING_REVIEW":
            raise ReviewRefusedError(
                f"Migration {migration_id} is not waiting for review (status {status})."
            )

        executed = approve and column_name is not None
        if executed:
            await _run_approved(ddl, table_name, column_name, payload, deadline, conn)
        new_status = "APPLIED" if approve else "ROLLED_BACK"
        await conn.execute(
            """
            UPDATE schema_migration_log
            SET status = %s, reviewed_by = %s,
                applied_at = CASE WHEN %s THEN clock_timestamp() ELSE applied_at END
            WHERE id = %s
            """,
            (new_status, reviewer, executed, migration_id),
        )
    return Review(new_status, reviewer, table_name, executed)


async def _set_timeouts(statement_s: float, conn: AsyncConnection) -> None:
    """Limit lock waits and statements until the end of the transaction."""
    await conn.execute(
        "SELECT set_config('lock_timeout', %s, true), "
        "set_config('statement_timeout', %s, true)",
        (f"{int(REVIEW_LOCK_TIMEOUT_S * 1000)}ms", f"{int(statement_s * 1000)}ms"),
    )


async def _run_approved(
    ddl: str, table_name: str, column_name: str, payload: object, deadline: float,
    conn: AsyncConnection,
) -> None:
    """Check an approved type change against the live schema and execute it.

    Runs in the caller's transaction, which must be rolled back if this raises.
    """
    name = f"{table_name}.{column_name}"
    if not is_approvable(ddl, table_name, column_name):
        raise ReviewRefusedError(
            f"This proposal does not change the type of {name}, so it cannot be run. "
            "It can only be rejected."
        )

    try:
        await _lock_table(table_name, conn)
    except errors.UndefinedTable as exc:
        raise ReviewRefusedError(f"Table {table_name} no longer exists.") from exc
    except psycopg.OperationalError:
        raise
    except psycopg.Error as exc:
        raise _refused_by_postgres(name, exc) from exc

    if column_name not in {c.column_name for c in await get_columns(table_name, conn)}:
        raise ReviewRefusedError(f"Column {name} no longer exists.")
    if (reason := await lossy_type_change(ddl, conn)) is not None:
        logger.warning("review_proposal: refused DDL %r: %s", ddl, reason)
        raise ReviewRefusedError(
            f"The proposed type cannot hold every value that {name} can hold today, so the "
            "change could lose or alter stored data."
        )

    value = payload.get(column_name) if isinstance(payload, dict) else None
    if value is None:
        raise ReviewRefusedError(
            f"The log does not have the value of {name} that caused this proposal, so there "
            "is no way to check that the change would help."
        )
    column = column_after(ddl)
    if column is None or not column_holds(column, value):
        raise ReviewRefusedError(
            f"The proposed type would not hold the value of {name} that caused this "
            "proposal, so the change would not help."
        )

    logger.info("review_proposal: executing approved DDL: %s", ddl)
    await _set_timeouts(max(deadline - time.monotonic(), 1.0), conn)
    try:
        await execute_single(conn, ddl)
    except psycopg.OperationalError:
        raise                           # a timeout or a lost connection, not a verdict
    except psycopg.Error as exc:
        raise _refused_by_postgres(name, exc) from exc


def _refused_by_postgres(name: str, exc: psycopg.Error) -> ReviewRefusedError:
    """The error's name only: its message can quote stored values."""
    kind = type(exc).__name__
    logger.error("review_proposal: PostgreSQL refused to change %s (%s)", name, kind)
    return ReviewRefusedError(
        f"PostgreSQL refused to change {name} ({kind}). A view, a generated column or a "
        "constraint may depend on it."
    )

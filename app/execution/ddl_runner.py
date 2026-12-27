"""
app/execution/ddl_runner.py
────────────────────────────
Transactional DDL execution and schema_migration_log writes.

Rules (from AGENT.md ## ExecutionAgent Node):
- Wrap DDL in BEGIN; ... COMMIT; — explicit transaction, never autocommit=True.
- On success: write to schema_migration_log including semantic_note and rag_context_used.
- On exception: ROLLBACK, raise DDLExecutionError.
- A proposal with requires_human_review (TYPE_CONFLICT) is never executed: run_ddl refuses
  it, record_for_review only logs it as PENDING_REVIEW.
- Only this module writes to schema_migration_log.
- All DB access via parameterized queries — no f-strings with payload values.
- The DDL is checked again here (one permitted statement, for the proposal's table and
  column, and no type change that could alter a value) and sent through execute_single,
  so nothing depends on the caller having validated it.
"""

from __future__ import annotations

import json
import logging

from psycopg import AsyncConnection

from app.agent.rule_engine import DDLProposal
from app.db.connection import execute_single
from app.validation.allowlist import check_ddl_target
from app.validation.type_change import lossy_type_change

logger = logging.getLogger(__name__)


# ── Custom error ──────────────────────────────────────────────────────────────

class DDLExecutionError(Exception):
    """Raised when DDL execution fails. Caught by execution_node.py."""

    def __init__(self, message: str, pg_error_message: str | None = None,
                 pg_traceback: str | None = None):
        super().__init__(message)
        self.message = message
        self.pg_error_message = pg_error_message
        self.pg_traceback = pg_traceback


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

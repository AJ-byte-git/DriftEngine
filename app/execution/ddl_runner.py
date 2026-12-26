"""
app/execution/ddl_runner.py
────────────────────────────
Transactional DDL execution and schema_migration_log writes.

Rules (from AGENT.md ## ExecutionAgent Node):
- Wrap DDL in BEGIN; ... COMMIT; — explicit transaction, never autocommit=True.
- On success: write to schema_migration_log including semantic_note and rag_context_used.
- On exception: ROLLBACK, raise DDLExecutionError.
- Only this module writes to schema_migration_log.
- All DB access via parameterized queries — no f-strings with payload values.
- The DDL is checked again here (one permitted statement, for the proposal's table and
  column, and no type change that could alter a value) and sent through execute_single, so nothing depends on the caller having
  validated it.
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
        DDLExecutionError: If DDL execution or log write fails.
    """
    ddl = proposal.ddl_statement
    allowed = check_ddl_target(
        ddl, proposal.target_table, proposal.column_name,
        allow_shadow=proposal.requires_human_review,
    )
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

            # Determine status — TYPE_CONFLICT proposals require human review.
            status = "PENDING_REVIEW" if proposal.requires_human_review else "APPLIED"

            # Write audit row to schema_migration_log.
            await conn.execute(
                """
                INSERT INTO schema_migration_log
                    (table_name, ddl_statement, drift_type, triggered_by_payload,
                     llm_generated, semantic_note, rag_context_used, status)
                VALUES
                    (%s, %s, %s, %s, %s, %s, %s, %s)
                """,
                (
                    proposal.target_table,
                    ddl,
                    proposal.drift_type_label,
                    json.dumps(payload),
                    proposal.llm_generated,
                    semantic_note,
                    json.dumps(proposal.rag_context_used) if proposal.rag_context_used else None,
                    status,
                ),
            )

        logger.info(
            "run_ddl: success — %s.%s drift_type=%s status=%s",
            proposal.target_table, proposal.column_name,
            proposal.drift_type_label, status,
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

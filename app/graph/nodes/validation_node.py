"""
app/graph/nodes/validation_node.py
────────────────────────────────────
LangGraph node wrapper for ValidationAgent.

Reads from state : ddl_proposal, target_table, drift_report, payload
Writes to state  : validation_result; terminal_status and terminal_reason on a failure

Three-stage gate — short-circuits on first failure:
  1. Syntax check  (syntax.py): exactly one statement
  2. Allowlist     (allowlist.py): a permitted statement, for this table and column
  3. Schema diff   (schema_diff.py) — skipped for INSERT rewrites from HealingAgent

A failed proposal is neither run nor recorded.  One for a TYPE_CONFLICT
(requires_human_review) also dead-letters the payload: terminal_status DLQ, failure_reason
TYPE_CONFLICT.  Any other ends in PENDING_REVIEW.

Rules:
- ValidationAgent has no knowledge of LLM or schema_migration_log.  It reaches the DLQ only
  through app.healing.loop.dead_letter.
- Returns ValidationResult.  The only exception out of this node is
  JobAlreadyWrittenError, for a job whose payload an earlier run has stored.
- Schema diff skipped when all proposals contain INSERT statements
  (i.e. HealingAgent rewrite path).
- One ValidationResult covers ALL proposals in ddl_proposal list;
  fails on the first failing proposal.
"""

import logging

from app.agent.rule_engine import DDLProposal
from app.db.connection import get_connection
from app.graph.state import GraphState
from app.healing.loop import dead_letter
from app.validation.allowlist import check_ddl_target, check_insert
from app.validation.schema_diff import check_schema_diff
from app.validation.syntax import ValidationResult, check_syntax

logger = logging.getLogger(__name__)


async def _refused(
    state: GraphState, proposal: DDLProposal, result: ValidationResult
) -> GraphState:
    """The terminal state for a *proposal* that failed validation."""
    logger.info(
        "validation_node: %s failed for %s.%s — %s", result.failure_stage,
        proposal.target_table, proposal.column_name, result.failure_reason,
    )
    state = {**state, "validation_result": result}
    if not proposal.requires_human_review:
        return {
            **state,
            "terminal_status": "PENDING_REVIEW",
            "terminal_reason": (
                f"Validation failed ({result.failure_stage}): {result.failure_reason}"
            ),
        }
    reason = state["drift_report"].conflict_reason("The proposed change failed validation")
    return {
        **state,
        **await dead_letter(
            state["target_table"], state["payload"], "TYPE_CONFLICT",
            f"{reason} Validation failed ({result.failure_stage}) for "
            f"{proposal.column_name}: {result.failure_reason}",
            state.get("job_id"),
        ),
    }


async def validation_node(state: GraphState) -> GraphState:
    """Async LangGraph node — ValidationAgent."""
    proposals = state.get("ddl_proposal")
    target_table = state["target_table"]

    if not proposals:
        logger.warning("validation_node: no ddl_proposal in state — passing vacuously")
        return {
            **state,
            "validation_result": ValidationResult(passed=True),
        }

    # Detect HealingAgent INSERT rewrite path:
    # If all proposals contain INSERT statements, skip schema diff.
    all_inserts = all(
        proposal.ddl_statement.strip().upper().startswith("INSERT")
        for proposal in proposals
    )

    async with get_connection() as conn:
        for proposal in proposals:
            sql = proposal.ddl_statement

            # ── Stage 1: Syntax ───────────────────────────────────────────────
            result = check_syntax(sql)
            if not result.passed:
                return await _refused(state, proposal, result)

            # ── Stage 2: Allowlist ────────────────────────────────────────────
            if all_inserts:
                result = check_insert(sql, target_table)
            else:
                result = check_ddl_target(
                    sql, target_table, proposal.column_name,
                    type_change_only=proposal.requires_human_review,
                )
            if not result.passed:
                return await _refused(state, proposal, result)

            # ── Stage 3: Schema diff (DDL only) ───────────────────────────────
            if not all_inserts:
                result = await check_schema_diff(
                    sql=sql,
                    existing_pg_type=proposal.__dict__.get("existing_pg_type")
                        or _get_existing_type(state, proposal.column_name),
                    conn=conn,
                )
                if not result.passed:
                    return await _refused(state, proposal, result)

    logger.info(
        "validation_node: all %d proposals passed validation", len(proposals)
    )
    return {
        **state,
        "validation_result": ValidationResult(passed=True),
    }


def _get_existing_type(state: GraphState, column_name: str) -> str | None:
    """Extract existing_pg_type for a column from the drift_report in state."""
    drift_report = state.get("drift_report")
    if drift_report is None:
        return None
    for item in drift_report.drift_items:
        if item.column_name == column_name:
            return item.existing_pg_type
    return None

"""
app/graph/nodes/execution_node.py
───────────────────────────────────
LangGraph node wrapper for ExecutionAgent.

Reads from state : ddl_proposal, validation_result, payload, target_table,
                   semantic_context
Writes to state  : insert_statement, execution_error

Orchestration:
  0. If a proposal requires a human review (TYPE_CONFLICT): execute nothing.  Record it as
     PENDING_REVIEW (ddl_runner.record_for_review), dead-letter the payload as
     TYPE_CONFLICT and end with terminal_status DLQ.
  1. If ddl_proposal is non-empty and contains DDL (not INSERT):
       a. Build semantic_note from SemanticContext graph hints.
       b. Run all DDL proposals via ddl_runner.run_all_ddl().
          Each statement commits on its own, so the schema cache is invalidated
          whether the run succeeds or a later statement fails.
          After they commit, write the DDL-dedup cache key
          (app.gateway.idempotency.ddl_dedup_store).
       c. On DDLExecutionError → set execution_error, route to healing.
  2. Re-query schema (always fresh) via insert_builder.build_insert().
  3. Execute INSERT via verified_insert.execute_verified_insert(): the row is kept
     only if it holds every payload value.
  4. On InsertExecutionError → set execution_error, route to healing.
  5. On success → set insert_statement, execution_error=None.

Rules:
- Always re-query information_schema after DDL commits — never use snapshot.
- execution_error set to InsertExecutionError (not DDLExecutionError) so
  HealingAgent can use it for INSERT rewrite; DDL failures are terminal.
"""

import json
import logging

from app.agent.rule_engine import DDLProposal
from app.cache.schema_cache import invalidate_schema
from app.db.connection import get_connection
from app.execution.ddl_runner import DDLExecutionError, record_for_review, run_all_ddl
from app.execution.insert_builder import build_insert
from app.execution.query_runner import InsertExecutionError
from app.execution.verified_insert import execute_verified_insert
from app.gateway.idempotency import ddl_dedup_store
from app.graph.state import GraphState
from app.healing.loop import dead_letter

logger = logging.getLogger(__name__)


async def _hold_for_review(
    state: GraphState, proposals: list[DDLProposal], semantic_note: str | None
) -> GraphState:
    """Record *proposals* as PENDING_REVIEW and dead-letter the payload."""
    outcome = "The proposed change is waiting for review"
    try:
        async with get_connection() as conn:
            await record_for_review(proposals, state["payload"], semantic_note, conn)
    except Exception as exc:  # noqa: BLE001 — the payload must still be dead-lettered
        logger.error(
            "execution_node: could not record a proposal for table=%s (%s)",
            state["target_table"], type(exc).__name__,      # the message can hold values
        )
        outcome = "The proposed change could not be recorded for review"
    return {
        **state,
        "insert_statement": None,
        "execution_error": None,
        **await dead_letter(
            state["target_table"], state["payload"], "TYPE_CONFLICT",
            state["drift_report"].conflict_reason(outcome), state.get("job_id"),
        ),
    }


async def execution_node(state: GraphState) -> GraphState:
    """Async LangGraph node — ExecutionAgent."""
    proposals = state.get("ddl_proposal") or []
    payload = state["payload"]
    target_table = state["target_table"]
    semantic_context = state.get("semantic_context")

    # ── Build semantic_note from graph hints ──────────────────────────────────
    semantic_note: str | None = None
    if semantic_context is not None:
        hints = semantic_context.semantic_graph_hints or []
        layer1 = semantic_context.layer1_overrides or {}
        parts = []
        if layer1:
            parts.append(f"Layer1 overrides: {json.dumps(layer1)}")
        if hints:
            hint_strs = [
                f"{h.source_table}.{h.source_column} → {h.related_table}.{h.related_column} "
                f"({h.relationship_type}, conf={h.confidence:.2f})"
                for h in hints
            ]
            parts.append("Graph hints: " + "; ".join(hint_strs))
        if parts:
            semantic_note = " | ".join(parts)

    # ── Step 0: a TYPE_CONFLICT proposal waits for a person ───────────────────
    held = [p for p in proposals if p.requires_human_review]
    if held:
        return await _hold_for_review(state, held, semantic_note)

    async with get_connection() as conn:
        # ── Step 1: Execute DDL proposals ─────────────────────────────────────
        # Filter out any INSERT-only proposals (HealingAgent rewrites);
        # only execute true DDL (ALTER TABLE statements).
        ddl_proposals = [
            p for p in proposals
            if not p.ddl_statement.strip().upper().startswith("INSERT")
        ]

        if ddl_proposals:
            try:
                await run_all_ddl(ddl_proposals, payload, semantic_note, conn)
                logger.info(
                    "execution_node: %d DDL proposals executed for table=%s",
                    len(ddl_proposals), target_table,
                )
                # The DDL has committed: cache the proposals for DDL dedup
                # (skips only generation next time; fail-open, never raises).
                drift_report = state.get("drift_report")
                if drift_report is not None:
                    await ddl_dedup_store(
                        state.get("source_id", "default"),
                        target_table,
                        drift_report,
                        ddl_proposals,
                    )
            except DDLExecutionError as exc:
                logger.error(
                    "execution_node: DDL failed for table=%s — %s",
                    target_table, exc,
                )
                # Wrap as InsertExecutionError so HealingAgent can process it.
                insert_err = InsertExecutionError(
                    message=f"DDL execution failed: {exc.message}",
                    pg_error_message=exc.pg_error_message,
                    pg_traceback=exc.pg_traceback,
                )
                return {
                    **state,
                    "insert_statement": None,
                    "execution_error": insert_err,
                }
            finally:
                # Also reached when a later statement failed: the earlier ones
                # have already committed.
                await invalidate_schema(
                    target_table, *(p.target_table for p in ddl_proposals)
                )

        # ── Step 2: Build INSERT (always fresh schema re-query) ───────────────
        try:
            insert_stmt = await build_insert(target_table, payload, conn)
            logger.debug(
                "execution_node: INSERT built — %s", insert_stmt.sql
            )
        except Exception as exc:
            logger.error(
                "execution_node: build_insert failed for table=%s — %s",
                target_table, exc,
            )
            import traceback  # noqa: PLC0415
            insert_err = InsertExecutionError(
                message=f"INSERT construction failed: {exc}",
                pg_error_message=str(exc),
                pg_traceback=traceback.format_exc(),
            )
            return {
                **state,
                "insert_statement": None,
                "execution_error": insert_err,
            }

        # ── Step 3: Execute INSERT ─────────────────────────────────────────────
        try:
            inserted_id = await execute_verified_insert(
                insert_stmt, target_table, payload, conn, state.get("job_id")
            )
            logger.info(
                "execution_node: INSERT success — table=%s id=%s",
                target_table, inserted_id,
            )
            return {
                **state,
                "insert_statement": insert_stmt,
                "execution_error": None,
                "terminal_status": "SUCCESS",
                "terminal_reason": f"Inserted row id={inserted_id}",
            }
        except InsertExecutionError as exc:
            logger.warning(
                "execution_node: INSERT failed for table=%s — %s",
                target_table, exc,
            )
            return {
                **state,
                "insert_statement": insert_stmt,
                "execution_error": exc,
            }

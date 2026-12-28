"""
app/graph/nodes/healing_node.py
─────────────────────────────────
LangGraph node wrapper for HealingAgent.

Reads from state : execution_error, insert_statement, payload, target_table,
                   heal_attempts
Writes to state  : heal_attempts, last_heal_sql, terminal_status,
                   terminal_reason

Orchestration:
  1. Check DLQ bypass conditions (ALLOWLIST failure, 23505, 23503).
     If bypass → write DLQ, set terminal_status="DLQ", return.
  2. Run run_healing_loop() for one healing attempt.
  3. Merge returned state fields back into GraphState.
  4. If _pending_dlq key present in result → write DLQ record.

Rules:
  - Never modify state["payload"].
  - heal_attempts in state reflects attempts already made before this node.
  - Route decision (retry vs DLQ vs SUCCESS) is made by supervisor via
    route_after_healing() in supervisor.py — not here.
"""

import logging

from app.db.connection import get_connection
from app.execution.query_runner import InsertExecutionError
from app.graph.state import GraphState
from app.healing.loop import (
    bypass_to_dlq,
    dlq_terminal_reason,
    run_healing_loop,
    should_bypass_healing,
    write_dlq,
)

logger = logging.getLogger(__name__)


async def healing_node(state: GraphState) -> GraphState:
    """Async LangGraph node — HealingAgent."""
    execution_error: InsertExecutionError | None = state.get("execution_error")
    payload = state["payload"]
    target_table = state["target_table"]
    heal_attempts: int = state.get("heal_attempts", 0)
    job_id = state.get("job_id")

    if execution_error is None:
        logger.warning("healing_node: no execution_error in state — nothing to heal")
        return state

    logger.info(
        "healing_node: starting heal attempt %d for table=%s error=%s",
        heal_attempts + 1, target_table, execution_error.pg_error_message,
    )

    async with get_connection() as conn:
        # ── Check DLQ bypass conditions ───────────────────────────────────────
        # Determine if the original validation produced an ALLOWLIST failure.
        validation_result = state.get("validation_result")
        validation_failure_stage = (
            validation_result.failure_stage
            if validation_result and not validation_result.passed
            else None
        )

        bypass, bypass_reason = should_bypass_healing(
            execution_error, validation_failure_stage
        )

        if bypass:
            logger.info(
                "healing_node: DLQ bypass condition met (%s) — skipping retry loop",
                bypass_reason,
            )
            result = await bypass_to_dlq(
                target_table=target_table,
                payload=payload,
                execution_error=execution_error,
                failure_reason=bypass_reason,
                heal_attempts=heal_attempts,
                rag_context_used=[],
                conn=conn,
                job_id=job_id,
            )
            return {**state, **_clean_result(result)}

        # ── Run one healing attempt ───────────────────────────────────────────
        result = await run_healing_loop(
            target_table=target_table,
            payload=payload,
            execution_error=execution_error,
            heal_attempts=heal_attempts,
            conn=conn,
            job_id=job_id,
        )

        # ── Handle pending DLQ write (from _maybe_dlq on validation failure) ──
        pending_dlq = result.pop("_pending_dlq", None)
        if pending_dlq is not None:
            written = await write_dlq(conn=conn, job_id=job_id, **pending_dlq)
            result["terminal_reason"] = dlq_terminal_reason(
                result.get("terminal_reason") or "", written
            )

    logger.info(
        "healing_node: attempt complete — heal_attempts=%d terminal_status=%s",
        result.get("heal_attempts", heal_attempts),
        result.get("terminal_status"),
    )

    return {**state, **_clean_result(result)}


def _clean_result(result: dict) -> dict:
    """Remove internal keys before merging into GraphState."""
    return {k: v for k, v in result.items() if not k.startswith("_")}

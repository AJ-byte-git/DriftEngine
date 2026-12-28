"""
app/observability/nodes.py
──────────────────────────
The span ``agent.{node}`` of each graph node, its attributes, and the metrics that can
be read from what a node did.  ``supervisor.build_graph`` wraps every node in
``instrumented``, so the nodes themselves hold no instrumentation.

Attributes are counts, flags, types and table names — never payload values, SQL,
``terminal_reason`` or error messages.
"""

from __future__ import annotations

import functools
import logging
import time
from typing import Any, Awaitable, Callable

from app.inspector.drift import DriftType
from app.observability import metrics, tracing

logger = logging.getLogger(__name__)


def instrumented(name: str, node: Callable[[Any], Awaitable[Any]]):
    """*node* inside its span.  The node's result and exceptions are unchanged."""

    @functools.wraps(node)
    async def run(state):
        writes: list[bool] = []
        token = tracing.write_log.set(writes)
        try:
            with tracing.span(f"agent.{name}") as span:
                started = time.perf_counter()
                result = await node(state)
                try:
                    observe = _OBSERVERS.get(name)
                    if observe is not None:
                        elapsed = time.perf_counter() - started
                        tracing.set_attributes(span, observe(state, result, elapsed, writes))
                except Exception as exc:  # noqa: BLE001 — must not fail the job
                    logger.debug("no telemetry for %s (%s)", name, type(exc).__name__)
                return result
        finally:
            tracing.write_log.reset(token)

    return run


# Each observer records its node's metrics and returns the span attributes.
# (state before, state after, seconds, memory-table writes)

def _guard(before, after, seconds, writes) -> dict:
    reachable = after.get("db_reachable")
    if not reachable:
        metrics.record_partition()
    return {"db.reachable": reachable, "db.latency_ms": round(seconds * 1000, 2)}


def _inspector(before, after, seconds, writes) -> dict:
    table = after["target_table"]
    items = after["drift_report"].drift_items
    for item in items:
        metrics.record_drift(table, item.drift_type.value)
    return {
        "table.name": table,
        "drift.types": sorted({item.drift_type.value for item in items}),
        "drift.item_count": sum(item.drift_type != DriftType.NO_DRIFT for item in items),
    }


def _semantic(before, after, seconds, writes) -> dict:
    context = after.get("semantic_context")
    if context is None:                       # the layer was not needed
        return {}
    return {
        "layer1.overrides_count": len(context.layer1_overrides),
        "rag.examples_retrieved": len(context.rag_examples),
        "embedding.model": context.embedding_model_used,
    }


def _ddl(before, after, seconds, writes) -> dict:
    proposals = after.get("ddl_proposal") or []
    return {
        "ddl.rule_based": any(not p.llm_generated for p in proposals),
        "ddl.llm_used": any(p.llm_generated for p in proposals),
        "ddl.proposal_count": len(proposals),
    }


def _validation(before, after, seconds, writes) -> dict:
    result = after.get("validation_result")
    if result is None:
        return {}
    return {"validation.passed": result.passed, "validation.failure_stage": result.failure_stage}


def _execution(before, after, seconds, writes) -> dict:
    proposals = after.get("ddl_proposal") or []
    error = after.get("execution_error")
    ran_ddl = any(
        not p.requires_human_review
        and not p.ddl_statement.strip().upper().startswith("INSERT")
        for p in proposals
    ) and not any(p.requires_human_review for p in proposals)
    ddl_failed = error is not None and error.message.startswith("DDL execution failed")
    return {
        "execution.ddl_ok": (not ddl_failed) if ran_ddl else None,
        "execution.insert_ok": after.get("terminal_status") == "SUCCESS",
    }


def _healing(before, after, seconds, writes) -> dict:
    attempts = after.get("heal_attempts", 0)
    terminal = after.get("terminal_status")
    if attempts > before.get("heal_attempts", 0):     # a bypass makes no attempt
        outcome = {"SUCCESS": "success", "DLQ": "exhausted"}.get(terminal, "failed")
        metrics.record_healing(after["target_table"], outcome)
    return {"healing.attempts": attempts, "healing.terminal": terminal or "retry"}


def _memory(before, after, seconds, writes) -> dict:
    return {"memory.records_written": sum(writes), "memory.pgvector_ok": all(writes)}


_OBSERVERS = {
    "connectivity_guard": _guard,
    "inspector": _inspector,
    "semantic": _semantic,
    "ddl": _ddl,
    "validation": _validation,
    "execution": _execution,
    "healing": _healing,
    "memory": _memory,
}

"""
app/graph/nodes/ddl_node.py
────────────────────────────
LangGraph node wrapper for DDLAgent.

Reads from state : drift_report, semantic_context, target_table
Writes to state  : ddl_proposal  (list[DDLProposal])

Orchestration per DriftItem:
  - NO_DRIFT        → skip (no DDL needed)
  - NEW_SCALAR      → rule_engine.generate_add_column_ddl()
  - TYPE_WIDENING   → rule_engine.generate_alter_column_ddl()
  - NEW_NESTED      → llm_agent.generate_nested_ddl()  [requires_human_review=False]
  - TYPE_CONFLICT   → llm_agent.generate_conflict_ddl() [requires_human_review=True],
                      unless a proposal for the column is already PENDING_REVIEW or was
                      rejected

A payload with a TYPE_CONFLICT is always dead-lettered and nothing is executed for it, so
only its conflicts get a proposal.  A valid proposal is recorded for review by
execution_node.  If every conflicting column already has one waiting or rejected, this
node dead-letters the payload itself, without an LLM call.

One DDLProposal per DriftItem — never batched.
LLM output wrapped in DDLProposal before being returned to state.

DDL dedup (app.gateway.idempotency.ddl_dedup): before generating anything, a Redis
lookup keyed by (source_id, table, drift fingerprint) may return the DDLProposal
list that already committed for an identical drift event.  A hit skips only
generation — validation and execution still run.  TYPE_CONFLICT drift never uses
the cache.  execution_node writes the key after the DDL commits.

Rules:
- rule_engine.py must not be imported from llm_agent.py and vice versa.
- LLMUnavailableError / LLMEmptyResponseError → set terminal_status DLQ, route to memory.
- LLMCircuitOpenError (LLM provider circuit breaker(s) OPEN, plan.md § Layer 7)
  → DLQ with terminal_reason "LLM_CIRCUIT_OPEN: ..." — the LLM was skipped.
- A DDL-level DLQ is terminal: the supervisor routes it straight to memory
  (route_after_ddl, master decision 25), so validation / execution / healing
  never run and the payload is not inserted.  Because healing is no longer
  reached, this node records the dead letter itself — one
  dlq_ingestion_failures row via app.healing.loop.dead_letter (the only module
  that holds the DLQ SQL).  failure_reason: TYPE_CONFLICT |
  LLM_CIRCUIT_OPEN | LLM_UNAVAILABLE.
"""

import logging
from dataclasses import replace

from app.agent.llm_agent import (
    LLMCircuitOpenError,
    LLMEmptyResponseError,
    LLMUnavailableError,
    generate_conflict_ddl,
    generate_nested_ddl,
)
from app.agent.rule_engine import DDLProposal, generate_rule_based_ddl
from app.db.connection import get_connection
from app.execution.ddl_runner import reviewed_columns
from app.gateway.idempotency import ddl_dedup
from app.graph.state import GraphState
from app.healing.loop import dead_letter
from app.inspector.drift import DriftReport, DriftType
from app.inspector.catalog import get_columns
from app.semantic.naming_conventions import apply_layer1_to_all

logger = logging.getLogger(__name__)


async def _reviewed(table_name: str) -> tuple[set[str], set[str]]:
    """(pending, rejected) columns; none of either if the log cannot be read."""
    try:
        async with get_connection() as conn:
            return await reviewed_columns(table_name, conn)
    except Exception as exc:
        logger.warning("_reviewed: query failed — %s", exc)
        return set(), set()


async def _dead_letter(
    state: GraphState,
    proposals: list[DDLProposal],
    failure_reason: str,
    terminal_reason: str,
) -> GraphState:
    """Record a DDL-level dead letter and return the terminal DLQ state."""
    return {
        **state,
        "ddl_proposal": proposals or None,
        **await dead_letter(
            state["target_table"], state["payload"], failure_reason, terminal_reason,
            state.get("job_id"),
        ),
    }


def _fits(
    cached: list[DDLProposal],
    drift_report: DriftReport,
    layer1_overrides: dict[str, str],
) -> bool:
    """True if every rule-made proposal in *cached* has the type this payload would get.

    The cache key describes the drift, not the values, and name rules read the values:
    the NUMERIC(18,4) cached for 1.5 must not be reused for 1.2345678.
    """
    wanted = {
        item.column_name: layer1_overrides.get(item.column_name) or item.inferred_pg_type
        for item in drift_report.drift_items
    }
    return all(
        p.llm_generated or p.ddl_statement.endswith(f" {wanted[p.column_name]}")
        for p in cached
    )


async def ddl_node(state: GraphState) -> GraphState:
    """Async LangGraph node — DDLAgent."""
    drift_report = state.get("drift_report")
    semantic_context = state.get("semantic_context")
    target_table = state["target_table"]

    if drift_report is None:
        logger.warning("ddl_node: drift_report is None — skipping")
        return state

    # Layer 1 overrides.  Computed here, from the payload values, whether or not the
    # semantic node ran: a name rule may only pick a type that keeps the value.
    layer1_overrides = apply_layer1_to_all(
        columns=[item.column_name for item in drift_report.drift_items],
        drift_type_map={
            item.column_name: item.drift_type for item in drift_report.drift_items
        },
        value_map=state["payload"],
    )

    # ── DDL dedup (plan.md § Layer 2, Part A) ────────────────────────────────
    # A hit replaces proposal *generation* only: the cached proposals still go
    # through validation_node and execution_node like freshly generated ones.
    # Written by execution_node after the DDL commits; fail-open without Redis.
    cached = await ddl_dedup(state.get("source_id", "default"), target_table, drift_report)
    if cached is not None and _fits(cached, drift_report, layer1_overrides):
        logger.info(
            "ddl_node: DDL dedup hit for table=%s — reusing %d cached proposals "
            "(generation skipped; validation and execution still run)",
            target_table, len(cached),
        )
        return {**state, "ddl_proposal": cached}

    # ── TYPE_CONFLICT: only the conflicts need a proposal, and only once ─────
    items = drift_report.drift_items
    if drift_report.conflicts:
        pending, rejected = await _reviewed(target_table)
        items = [i for i in drift_report.conflicts
                 if i.column_name not in pending | rejected]
        drift_report = replace(drift_report, rejected=[
            i.column_name for i in drift_report.conflicts if i.column_name in rejected
        ])
        state = {**state, "drift_report": drift_report}     # for execution_node's reason
        if not items:
            logger.info(
                "ddl_node: every conflict in %s has a proposal waiting for review or "
                "rejected — routing to DLQ without an LLM call", target_table,
            )
            return await _dead_letter(
                state, [], "TYPE_CONFLICT",
                drift_report.conflict_reason("A proposed change is already waiting for review"),
            )

    rag_examples_raw: list[dict] = []
    if semantic_context is not None:
        rag_examples_raw = [
            {
                "content": ex.content,
                "record_type": ex.record_type,
                "metadata": ex.metadata,
                "similarity_score": ex.similarity_score,
            }
            for ex in (semantic_context.rag_examples or [])
        ]

    # Fetch current schema columns for LLM prompts.
    schema_columns: list[str] = []
    try:
        async with get_connection() as conn:
            cols = await get_columns(target_table, conn)
            schema_columns = [f"{c.column_name}: {c.data_type}" for c in cols]
    except Exception as exc:
        logger.warning("ddl_node: failed to fetch schema columns for prompt: %s", exc)

    proposals: list[DDLProposal] = []

    for item in items:
        if item.drift_type == DriftType.NO_DRIFT:
            continue

        # ── Rule-based path ───────────────────────────────────────────────────
        proposal = generate_rule_based_ddl(target_table, item, layer1_overrides)
        if proposal is not None:
            proposals.append(proposal)
            continue

        # ── LLM path ──────────────────────────────────────────────────────────
        try:
            if item.drift_type == DriftType.NEW_NESTED:
                ddl_sql = await generate_nested_ddl(
                    table_name=target_table,
                    item=item,
                    schema_columns=schema_columns,
                    rag_examples=rag_examples_raw,
                )
                rag_used = rag_examples_raw[:3]
                proposals.append(DDLProposal(
                    ddl_statement=ddl_sql,
                    drift_type_label="JSONB_FALLBACK",
                    llm_generated=True,
                    requires_human_review=False,
                    rag_context_used=rag_used,
                    column_name=item.column_name,
                    target_table=target_table,
                ))

            elif item.drift_type == DriftType.TYPE_CONFLICT:
                ddl_sql = await generate_conflict_ddl(
                    table_name=target_table,
                    item=item,
                    schema_columns=schema_columns,
                    rag_examples=rag_examples_raw,
                )
                rag_used = rag_examples_raw[:3]
                proposals.append(DDLProposal(
                    ddl_statement=ddl_sql,
                    drift_type_label="LLM_GENERATED",
                    llm_generated=True,
                    requires_human_review=True,   # TYPE_CONFLICT always requires review
                    rag_context_used=rag_used,
                    column_name=item.column_name,
                    target_table=target_table,
                ))

        except LLMCircuitOpenError as exc:
            logger.error(
                "ddl_node: LLM circuit OPEN for %s.%s (%s) — routing to DLQ",
                target_table, item.column_name, exc,
            )
            return await _dead_letter(
                state, proposals, "LLM_CIRCUIT_OPEN",
                f"LLM_CIRCUIT_OPEN: LLM skipped for {item.column_name} ({exc})",
            )
        except (LLMUnavailableError, LLMEmptyResponseError) as exc:
            logger.error(
                "ddl_node: LLM failed for %s.%s (%s) — routing to DLQ",
                target_table, item.column_name, exc,
            )
            return await _dead_letter(
                state, proposals, "LLM_UNAVAILABLE",
                f"LLM unavailable for {item.column_name}: {exc}",
            )

    logger.info(
        "ddl_node: generated %d DDL proposals for table=%s",
        len(proposals), target_table,
    )

    return {**state, "ddl_proposal": proposals if proposals else None}

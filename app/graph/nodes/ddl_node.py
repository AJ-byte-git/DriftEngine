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
  - TYPE_CONFLICT   → llm_agent.generate_conflict_ddl() [requires_human_review=True]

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
  dlq_ingestion_failures row via app.healing.loop.write_dlq (the only module
  that holds the DLQ SQL).  failure_reason: SHADOW_COLUMN_EXISTS |
  LLM_CIRCUIT_OPEN | LLM_UNAVAILABLE.
"""

import logging

from app.agent.llm_agent import (
    LLMCircuitOpenError,
    LLMEmptyResponseError,
    LLMUnavailableError,
    generate_conflict_ddl,
    generate_nested_ddl,
)
from app.agent.rule_engine import DDLProposal, generate_rule_based_ddl
from app.db.connection import get_connection
from app.gateway.idempotency import ddl_dedup
from app.graph.state import GraphState
from app.healing.loop import dlq_terminal_reason, write_dlq
from app.inspector.drift import DriftReport, DriftType
from app.inspector.catalog import get_columns
from app.semantic.naming_conventions import apply_layer1_to_all

logger = logging.getLogger(__name__)


async def _shadow_column_exists(table_name: str, column_name: str) -> bool:
    """Return True if any shadow column for *column_name* already exists in *table_name*.

    Shadow columns are named with the pattern: {column_name}_{suffix}
    e.g. amount_text, amount_shadow, amount_bigint, amount_double_shadow.
    Querying information_schema for columns whose name starts with
    '{column_name}_' is sufficient to detect any existing shadow.

    This prevents unbounded shadow column proliferation when the same
    TYPE_CONFLICT is encountered across multiple payloads.
    """
    from app.db.connection import get_connection  # noqa: PLC0415
    prefix = column_name + "_"
    try:
        async with get_connection() as conn:
            cur = await conn.execute(
                """
                SELECT 1 FROM information_schema.columns
                WHERE table_schema = 'public'
                  AND table_name   = %s
                  AND column_name  LIKE %s
                LIMIT 1
                """,
                (table_name, prefix + "%"),
            )
            row = await cur.fetchone()
            return row is not None
    except Exception as exc:
        logger.warning("_shadow_column_exists: query failed — %s", exc)
        return False


async def _dead_letter(
    state: GraphState,
    proposals: list[DDLProposal],
    failure_reason: str,
    terminal_reason: str,
) -> GraphState:
    """Record a DDL-level dead letter and return the terminal DLQ state.

    Writes one dlq_ingestion_failures row on a fresh pool connection (clean
    transaction).  If the row cannot be written — write_dlq returns False, or no
    connection is available — a CRITICAL is logged and terminal_reason is
    prefixed ``DLQ_WRITE_FAILED:``; terminal_status stays DLQ.  Never raises.
    """
    target_table = state["target_table"]
    written = False
    try:
        async with get_connection() as conn:
            written = await write_dlq(
                target_table=target_table,
                payload=state["payload"],
                failure_reason=failure_reason,
                pg_error_message=terminal_reason,
                pg_traceback=None,
                retry_count=0,
                last_attempted_sql=None,
                rag_context_used=[],
                conn=conn,
            )
    except Exception as exc:  # noqa: BLE001 — the DLQ outcome must still be returned
        logger.critical(
            "ddl_node: could not record DLQ row for %s — no connection (%s)",
            target_table, type(exc).__name__,
        )
    return {
        **state,
        "ddl_proposal": proposals or None,
        "terminal_status": "DLQ",
        "terminal_reason": dlq_terminal_reason(terminal_reason, written),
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

    for item in drift_report.drift_items:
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
                # ── Shadow column proliferation guard ─────────────────────────
                # Before calling the LLM, check if any shadow column for this
                # column already exists (e.g. amount_text, amount_shadow, amount_bigint).
                # If yes — skip DDL entirely and route to DLQ to avoid unbounded
                # shadow column accumulation.
                shadow_exists = await _shadow_column_exists(target_table, item.column_name)
                if shadow_exists:
                    logger.warning(
                        "ddl_node: shadow column already exists for %s.%s — "
                        "routing to DLQ (SHADOW_COLUMN_EXISTS) instead of generating more",
                        target_table, item.column_name,
                    )
                    return await _dead_letter(
                        state, proposals, "SHADOW_COLUMN_EXISTS",
                        f"SHADOW_COLUMN_EXISTS: a shadow column for {item.column_name} already exists in {target_table}",
                    )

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

"""
app/graph/nodes/memory_node.py
────────────────────────────────
LangGraph node wrapper for MemoryAgent.

Reads from state : entire GraphState
Writes to state  : memory_written (set to True)

Always the final node before END. Runs regardless of terminal_status.

Write paths:
  terminal_status == "SUCCESS":
    - DRIFT_EVENT  per resolved drift item  (content: "{table}.{col}: {type} → {ddl}")
    - SCHEMA_SNAPSHOT  (content: concatenated "{col}: {pg_type}" for all columns)
    - VALIDATED_DDL    (content: the DDL statement that passed validation)

  terminal_status == "DLQ":
    - DLQ_RECORD   (content: "{table}.{col}: error: {pg_error_message}")
    - DRIFT_EVENT  with outcome "DLQ"

  terminal_status == "PENDING_REVIEW":
    - DRIFT_EVENT  with outcome "PENDING_REVIEW"

  terminal_status == "DB_UNAVAILABLE":
    - NO database or pgvector access at all (the primary was unreachable).
    - Log a warning with job_id + table, return memory_written=False.
    - Defensive no-op: connectivity_guard_node routes straight to END in the
      normal flow, so this branch only guards against a mis-wired graph.

  Always (any terminal_status except DB_UNAVAILABLE):
    - Write graph hints to vector_semantic_graph when
      semantic_context.semantic_graph_hints is non-empty AND
      confidence > settings.semantic_graph_confidence_threshold

Rules (docs/architecture/guide.md § MemoryAgent Node):
- Only MemoryAgent writes to vector_drift_memory and vector_semantic_graph.
- Write failures are caught and logged — never raised. Memory writes are
  best-effort and must never block the HTTP response.
- Embedding failures: degrade gracefully — use zero vector and log.
- memory_written set to True regardless of write success/failure
  (except DB_UNAVAILABLE, where it is False because nothing was attempted).
"""

from __future__ import annotations

import logging

from app.config import settings
from app.db.connection import get_connection
from app.graph.state import GraphState
from app.inspector.catalog import get_columns
from app.observability import tracing
from app.semantic.embeddings import EmbeddingUnavailableError, embed
from app.semantic.vector_store import write_embedding, write_semantic_graph_entry

logger = logging.getLogger(__name__)

# Zero vector used as fallback when embedding is unavailable.
_ZERO_VECTOR = [0.0] * 768


# ── Embedding helper (best-effort) ────────────────────────────────────────────

async def _safe_embed(text: str) -> list[float]:
    """Return embedding vector or zero-vector on failure. Never raises."""
    try:
        vector, _ = await embed(text)
        return vector
    except EmbeddingUnavailableError:
        logger.warning("_safe_embed: embedding unavailable — using zero vector")
        return _ZERO_VECTOR
    except Exception as exc:
        logger.warning("_safe_embed: unexpected error (%s) — using zero vector", exc)
        return _ZERO_VECTOR


# ── Schema snapshot builder ───────────────────────────────────────────────────

async def _build_schema_snapshot(table_name: str, conn) -> str:
    """Return concatenated 'col: pg_type' string for the target table."""
    try:
        cols = await get_columns(table_name, conn)
        return ", ".join(f"{c.column_name}: {c.data_type}" for c in cols)
    except Exception as exc:
        logger.warning("_build_schema_snapshot: failed for %s — %s", table_name, exc)
        return ""


# ── Write paths ───────────────────────────────────────────────────────────────

async def _write_success(state: GraphState, conn) -> None:
    """Write DRIFT_EVENT, SCHEMA_SNAPSHOT, VALIDATED_DDL on SUCCESS."""
    target_table = state["target_table"]
    drift_report = state.get("drift_report")
    ddl_proposals = state.get("ddl_proposal") or []

    # ── DRIFT_EVENT per resolved drift item ───────────────────────────────────
    if drift_report:
        for item in drift_report.drift_items:
            # Find the matching DDL proposal for this item.
            ddl_str = next(
                (p.ddl_statement for p in ddl_proposals
                 if p.column_name == item.column_name),
                "",
            )
            content = (
                f"{target_table}.{item.column_name}: "
                f"{item.inferred_pg_type} → {ddl_str}"
            )
            vector = await _safe_embed(content)
            await write_embedding(
                embedding=vector,
                content=content,
                record_type="DRIFT_EVENT",
                metadata={
                    "table": target_table,
                    "column": item.column_name,
                    "drift_type": item.drift_type.value,
                    "outcome": "SUCCESS",
                    "inferred_type": item.inferred_pg_type,
                },
                db_conn=conn,
            )

    # ── SCHEMA_SNAPSHOT ───────────────────────────────────────────────────────
    snapshot_text = await _build_schema_snapshot(target_table, conn)
    if snapshot_text:
        vector = await _safe_embed(snapshot_text)
        await write_embedding(
            embedding=vector,
            content=snapshot_text,
            record_type="SCHEMA_SNAPSHOT",
            metadata={"table": target_table, "outcome": "SUCCESS"},
            db_conn=conn,
        )

    # ── VALIDATED_DDL per proposal ────────────────────────────────────────────
    for proposal in ddl_proposals:
        if not proposal.ddl_statement.strip().upper().startswith("INSERT"):
            ddl_content = proposal.ddl_statement
            vector = await _safe_embed(ddl_content)
            await write_embedding(
                embedding=vector,
                content=ddl_content,
                record_type="VALIDATED_DDL",
                metadata={
                    "table": target_table,
                    "drift_type": proposal.drift_type_label,
                    "llm_generated": proposal.llm_generated,
                    "validation_outcome": "PASSED",
                },
                db_conn=conn,
            )


async def _write_dlq(state: GraphState, conn) -> None:
    """Write DLQ_RECORD and DRIFT_EVENT on DLQ terminal status."""
    target_table = state["target_table"]
    execution_error = state.get("execution_error")
    drift_report = state.get("drift_report")

    pg_error = ""
    if execution_error is not None:
        pg_error = execution_error.pg_error_message or ""

    # ── DLQ_RECORD ────────────────────────────────────────────────────────────
    # Use the first drift item column name for the content string, or "unknown".
    col_name = "unknown"
    if drift_report and drift_report.drift_items:
        col_name = drift_report.drift_items[0].column_name

    content = f"{target_table}.{col_name}: error: {pg_error}"
    vector = await _safe_embed(content)
    await write_embedding(
        embedding=vector,
        content=content,
        record_type="DLQ_RECORD",
        metadata={
            "table": target_table,
            "column": col_name,
            "failure_reason": state.get("terminal_reason", ""),
            "retry_count": state.get("heal_attempts", 0),
        },
        db_conn=conn,
    )

    # ── DRIFT_EVENT with outcome DLQ ──────────────────────────────────────────
    if drift_report:
        for item in drift_report.drift_items:
            event_content = (
                f"{target_table}.{item.column_name}: "
                f"{item.inferred_pg_type} → DLQ"
            )
            vector = await _safe_embed(event_content)
            await write_embedding(
                embedding=vector,
                content=event_content,
                record_type="DRIFT_EVENT",
                metadata={
                    "table": target_table,
                    "column": item.column_name,
                    "drift_type": item.drift_type.value,
                    "outcome": "DLQ",
                },
                db_conn=conn,
            )


async def _write_pending_review(state: GraphState, conn) -> None:
    """Write DRIFT_EVENT with outcome PENDING_REVIEW."""
    target_table = state["target_table"]
    drift_report = state.get("drift_report")

    if drift_report:
        for item in drift_report.drift_items:
            content = (
                f"{target_table}.{item.column_name}: "
                f"{item.inferred_pg_type} → PENDING_REVIEW"
            )
            vector = await _safe_embed(content)
            await write_embedding(
                embedding=vector,
                content=content,
                record_type="DRIFT_EVENT",
                metadata={
                    "table": target_table,
                    "column": item.column_name,
                    "drift_type": item.drift_type.value,
                    "outcome": "PENDING_REVIEW",
                },
                db_conn=conn,
            )


async def _write_graph_hints(state: GraphState, conn) -> None:
    """Write cross-table graph hints when confidence > threshold."""
    semantic_context = state.get("semantic_context")
    if semantic_context is None:
        return

    hints = semantic_context.semantic_graph_hints or []
    threshold = settings.semantic_graph_confidence_threshold

    for hint in hints:
        if hint.confidence <= threshold:
            logger.debug(
                "_write_graph_hints: skipping hint %s.%s → %s.%s "
                "(confidence=%.2f ≤ threshold=%.2f)",
                hint.source_table, hint.source_column,
                hint.related_table, hint.related_column,
                hint.confidence, threshold,
            )
            continue

        description = (
            f"{hint.source_table}.{hint.source_column} → "
            f"{hint.related_table}.{hint.related_column} "
            f"({hint.relationship_type})"
        )
        vector = await _safe_embed(description)

        # ── Deduplication check ───────────────────────────────────────────────
        # Before writing, check if this FK relationship already exists.
        # If it does and the confidence is the same or higher, skip.
        # If new confidence is higher, update — otherwise skip.
        try:
            cur = await conn.execute(
                """
                SELECT id, confidence FROM vector_semantic_graph
                WHERE source_table   = %s
                  AND source_column  = %s
                  AND related_table  = %s
                  AND related_column = %s
                LIMIT 1
                """,
                (hint.source_table, hint.source_column,
                 hint.related_table, hint.related_column),
            )
            existing = await cur.fetchone()
            if existing is not None:
                existing_confidence = float(existing[1])
                if hint.confidence <= existing_confidence:
                    logger.debug(
                        "_write_graph_hints: skipping duplicate hint %s "
                        "(existing conf=%.2f >= new conf=%.2f)",
                        description, existing_confidence, hint.confidence,
                    )
                    continue
                # New confidence is higher — update existing row
                await conn.execute(
                    "UPDATE vector_semantic_graph SET confidence=%s, embedding=%s::vector "
                    "WHERE id=%s",
                    (hint.confidence, vector, existing[0]),
                )
                logger.debug(
                    "_write_graph_hints: updated hint %s confidence %.2f→%.2f",
                    description, existing_confidence, hint.confidence,
                )
                continue
        except Exception as exc:
            logger.warning("_write_graph_hints: dedup check failed — %s", exc)

        await write_semantic_graph_entry(
            source_table=hint.source_table,
            source_column=hint.source_column,
            related_table=hint.related_table,
            related_column=hint.related_column,
            relationship_type=hint.relationship_type,
            confidence=hint.confidence,
            embedding=vector,
            db_conn=conn,
        )
        logger.debug(
            "_write_graph_hints: wrote hint %s (conf=%.2f)",
            description, hint.confidence,
        )


# ── Node entrypoint ───────────────────────────────────────────────────────────

async def memory_node(state: GraphState) -> GraphState:
    """Async LangGraph node — MemoryAgent. Always the final node before END."""
    terminal_status = state.get("terminal_status")
    target_table = state.get("target_table", "unknown")

    # ── DB_UNAVAILABLE: must short-circuit BEFORE any connection is acquired ──
    # The primary was unreachable, so writing to it is unsafe.  Never raises.
    if terminal_status == "DB_UNAVAILABLE":
        logger.warning(
            "connectivity_guard fired — primary unreachable. "
            "Skipping all pgvector writes. job_id=%s table=%s",
            state.get("job_id", "unknown"), target_table,
        )
        return {**state, "memory_written": False}

    logger.info(
        "memory_node: writing outcomes for table=%s terminal_status=%s",
        target_table, terminal_status,
    )

    try:
        async with get_connection() as conn:
            # ── Status-specific writes ────────────────────────────────────────
            if terminal_status == "SUCCESS":
                await _write_success(state, conn)

            elif terminal_status == "DLQ":
                await _write_dlq(state, conn)

            elif terminal_status == "PENDING_REVIEW":
                await _write_pending_review(state, conn)

            else:
                # None (graph reached memory without a terminal outcome, e.g. the
                # defensive inspector fallback) or any unrecognised value.
                # DB_UNAVAILABLE never gets here — it returned above.
                logger.warning(
                    "memory_node: no recognised terminal_status (%r) — skipping "
                    "status-specific writes",
                    terminal_status,
                )

            # ── Always write graph hints (any terminal status) ────────────────
            await _write_graph_hints(state, conn)

    except Exception as exc:
        # Memory writes are best-effort — never block the HTTP response.
        logger.error(
            "memory_node: unexpected error during memory writes: %s",
            exc, exc_info=True,
        )
        tracing.record_store_write(False)

    logger.info("memory_node: complete — memory_written=True")
    return {**state, "memory_written": True}

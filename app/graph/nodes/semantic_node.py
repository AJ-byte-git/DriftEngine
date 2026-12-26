"""
app/graph/nodes/semantic_node.py
─────────────────────────────────
LangGraph node wrapper for SemanticAnalysisAgent.

Reads from state : drift_report, target_table, payload
Writes to state  : semantic_context

Invocation condition (from AGENT.md):
  Runs when drift_report contains NEW_NESTED or TYPE_CONFLICT items,
  OR when Layer 1 produces any override for a NEW_SCALAR item.
  For pure NEW_SCALAR / TYPE_WIDENING with no Layer 1 overrides → skipped,
  semantic_context remains None.

Orchestration:
  1. Check if semantic layer should run (invocation condition).
  2. Call build_semantic_context() to assemble all three layers.
  3. On EmbeddingUnavailableError → SemanticContext with empty RAG, continue.
     gemini_embedding circuit OPEN → empty RAG, embedding_model_used
     "circuit_open" (set by rag_retriever; EmbeddingCircuitOpenError is also
     handled here defensively).  Any other unavailability → "unavailable".
  4. Write semantic_context to state.
"""

import logging

from app.db.connection import get_connection
from app.graph.state import GraphState
from app.inspector.drift import DriftType
from app.semantic.embeddings import EmbeddingCircuitOpenError, EmbeddingUnavailableError
from app.semantic.naming_conventions import apply_layer1
from app.semantic.rag_retriever import SemanticContext, build_semantic_context

logger = logging.getLogger(__name__)


async def semantic_node(state: GraphState) -> GraphState:
    """Async LangGraph node — SemanticAnalysisAgent."""
    drift_report = state.get("drift_report")
    target_table = state["target_table"]

    if drift_report is None:
        logger.warning("semantic_node: drift_report is None — skipping")
        return state

    # ── Invocation condition check ────────────────────────────────────────────
    # Run if any NEW_NESTED or TYPE_CONFLICT item exists.
    has_complex = any(
        item.drift_type in (DriftType.NEW_NESTED, DriftType.TYPE_CONFLICT)
        for item in drift_report.drift_items
    )

    # Also run if Layer 1 produces any override for a NEW_SCALAR item.
    # Pass the actual payload value so value-aware rules work correctly
    # (e.g. _id → BIGINT only when value is int, not a string token).
    payload = state.get("payload", {})
    has_layer1_override = any(
        apply_layer1(item.column_name, item.drift_type, payload.get(item.column_name)) is not None
        for item in drift_report.drift_items
        if item.drift_type == DriftType.NEW_SCALAR
    )

    if not has_complex and not has_layer1_override:
        logger.info(
            "semantic_node: no complex drift and no Layer 1 overrides — skipping "
            "(semantic_context remains None)"
        )
        return state

    logger.info(
        "semantic_node: running for table=%s (complex=%s, layer1=%s)",
        target_table, has_complex, has_layer1_override,
    )

    # ── Build semantic context ────────────────────────────────────────────────
    try:
        async with get_connection() as conn:
            semantic_context = await build_semantic_context(
                drift_report=drift_report,
                target_table=target_table,
                db_conn=conn,
                payload=payload,
            )
    except EmbeddingCircuitOpenError as exc:
        # Defensive: rag_retriever normally absorbs this and reports circuit_open.
        logger.warning(
            "semantic_node: embedding circuit OPEN (%s) — returning empty SemanticContext",
            exc,
        )
        semantic_context = SemanticContext(
            layer1_overrides={},
            rag_examples=[],
            semantic_graph_hints=[],
            embedding_model_used="circuit_open",
        )
    except EmbeddingUnavailableError as exc:
        # Degrade gracefully — empty RAG context, LLM still called without it.
        logger.warning(
            "semantic_node: embedding unavailable (%s) — returning empty SemanticContext",
            exc,
        )
        semantic_context = SemanticContext(
            layer1_overrides={},
            rag_examples=[],
            semantic_graph_hints=[],
            embedding_model_used="unavailable",
        )
    except Exception as exc:
        logger.error("semantic_node: unexpected error — %s", exc, exc_info=True)
        semantic_context = SemanticContext(
            layer1_overrides={},
            rag_examples=[],
            semantic_graph_hints=[],
            embedding_model_used="unavailable",
        )

    logger.info(
        "semantic_node: done — layer1=%d rag=%d hints=%d model=%s",
        len(semantic_context.layer1_overrides),
        len(semantic_context.rag_examples),
        len(semantic_context.semantic_graph_hints),
        semantic_context.embedding_model_used,
    )

    return {**state, "semantic_context": semantic_context}

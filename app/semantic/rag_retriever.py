"""
app/semantic/rag_retriever.py
──────────────────────────────
Top-K cosine similarity retrieval and SemanticContext assembly.

Assembles all three semantic layers into a SemanticContext:
  Layer 1 — naming convention overrides (from naming_conventions.py)
  Layer 2 — pgvector RAG retrieval (from vector_store.search_similar)
  Layer 3 — cross-table graph hints (from semantic_graph.py)

Rules (docs/architecture/guide.md § SemanticAnalysisAgent Node):
- Embed context string: "{table}.{col}: {drift_type} value_sample: {sample}"
- Query vector_drift_memory with cosine similarity
- Return top-K as list[RAGExample]
- If embedding unavailable → return empty list, set embedding_model_used "unavailable"
- If the gemini_embedding circuit is OPEN → return empty list, set
  embedding_model_used "circuit_open" (plan.md § Layer 7), and stop embedding
  the remaining items (they would fail fast anyway)
- SemanticContext.layer1_overrides populated from naming_conventions.apply_layer1_to_all()
- SemanticContext.rag_examples populated from vector_store.search_similar()
- SemanticContext.semantic_graph_hints populated from semantic_graph.get_graph_hints()
"""

from __future__ import annotations

import logging
from dataclasses import dataclass, field

from psycopg import AsyncConnection

from app.config import settings
from app.inspector.drift import DriftItem, DriftReport, DriftType
from app.semantic.embeddings import (
    EmbeddingCircuitOpenError,
    EmbeddingUnavailableError,
    embed,
)
from app.semantic.naming_conventions import apply_layer1_to_all
from app.semantic.vector_store import search_similar

logger = logging.getLogger(__name__)


# ── Output dataclasses ────────────────────────────────────────────────────────

@dataclass
class RAGExample:
    """A single retrieved record from vector_drift_memory."""
    content: str
    record_type: str
    metadata: dict
    similarity_score: float


@dataclass
class GraphHint:
    """An inferred cross-table relationship from vector_semantic_graph."""
    source_table: str
    source_column: str
    related_table: str
    related_column: str
    relationship_type: str   # INFERRED_FK | NAMING_PATTERN | SHARED_PREFIX
    confidence: float


@dataclass
class SemanticContext:
    """Aggregated semantic enrichment for one drift analysis run."""
    layer1_overrides: dict[str, str]          # column_name → overridden PG type
    rag_examples: list[RAGExample]            # top-K from pgvector
    semantic_graph_hints: list[GraphHint]     # cross-table relationship suggestions
    embedding_model_used: str                 # "gemini" | "unavailable" | "circuit_open"


# ── Context string builder ────────────────────────────────────────────────────

def _build_context_string(table: str, item: DriftItem) -> str:
    """Build the text string to embed for a single DriftItem.

    Format: "{table}.{col}: {drift_type} value_sample: {sample}"
    value_sample is truncated to 200 characters.
    """
    sample = (item.value_sample or "")[:200]
    return f"{table}.{item.column_name}: {item.drift_type.value} value_sample: {sample}"


# ── RAG retrieval ─────────────────────────────────────────────────────────────

async def _retrieve_rag_examples(
    context_string: str,
    record_type_filter: str | None,
    db_conn: AsyncConnection,
) -> tuple[list[RAGExample], str]:
    """Embed context_string and retrieve top-K similar records.

    Returns:
        (rag_examples, model_used) — rag_examples is empty list on failure.
    """
    try:
        vector, model_used = await embed(context_string)
    except EmbeddingCircuitOpenError as exc:
        logger.warning("_retrieve_rag_examples: embedding circuit OPEN — %s", exc)
        return [], "circuit_open"
    except EmbeddingUnavailableError as exc:
        logger.warning("_retrieve_rag_examples: embedding unavailable — %s", exc)
        return [], "unavailable"

    raw_results = await search_similar(
        embedding=vector,
        record_type_filter=record_type_filter,
        top_k=settings.rag_top_k,
        db_conn=db_conn,
    )

    examples = [
        RAGExample(
            content=r["content"],
            record_type=r["record_type"],
            metadata=r["metadata"] or {},
            similarity_score=r["similarity_score"],
        )
        for r in raw_results
    ]
    return examples, model_used


# ── Public interface ──────────────────────────────────────────────────────────

async def build_semantic_context(
    drift_report: DriftReport,
    target_table: str,
    db_conn: AsyncConnection,
    payload: dict | None = None,
) -> SemanticContext:
    """Assemble a SemanticContext for all drift items in *drift_report*.

    Layer 1 — synchronous, pure pattern matching.
    Layer 2 — async pgvector retrieval (one query per relevant drift item,
               deduplicated by content).
    Layer 3 — cross-table graph hints from semantic_graph module.

    Args:
        drift_report:  DriftReport from InspectorAgent.
        target_table:  Name of the target table.
        db_conn:       Open psycopg3 AsyncConnection.
        payload:       The payload the report is about; Layer 1 checks its values.

    Returns:
        SemanticContext with all three layers populated.
    """
    # ── Layer 1 ───────────────────────────────────────────────────────────────
    drift_type_map = {
        item.column_name: item.drift_type
        for item in drift_report.drift_items
    }
    layer1_overrides = apply_layer1_to_all(
        columns=list(drift_type_map.keys()),
        drift_type_map=drift_type_map,
        value_map=payload,
    )
    logger.debug(
        "build_semantic_context: Layer 1 overrides=%s", layer1_overrides
    )

    # ── Layer 2 ───────────────────────────────────────────────────────────────
    # Retrieve RAG examples for drift items that need semantic enrichment.
    # We embed each relevant item and merge results, deduplicating by content.
    rag_examples: list[RAGExample] = []
    model_used = "unavailable"
    seen_contents: set[str] = set()

    relevant_items = [
        item for item in drift_report.drift_items
        if item.drift_type in (
            DriftType.NEW_SCALAR,
            DriftType.NEW_NESTED,
            DriftType.TYPE_CONFLICT,
            DriftType.TYPE_WIDENING,
        )
    ]

    for item in relevant_items:
        ctx_str = _build_context_string(target_table, item)
        examples, m = await _retrieve_rag_examples(
            context_string=ctx_str,
            record_type_filter=None,  # retrieve all relevant record types
            db_conn=db_conn,
        )
        if m == "circuit_open":
            # Breaker OPEN: keep any examples already retrieved, but skip the
            # remaining items.  Report circuit_open unless an earlier item
            # was actually embedded.
            if model_used == "unavailable":
                model_used = "circuit_open"
            break
        if m != "unavailable":
            model_used = m
        for ex in examples:
            if ex.content not in seen_contents:
                seen_contents.add(ex.content)
                rag_examples.append(ex)
        # Cap at top-K after merging
        if len(rag_examples) >= settings.rag_top_k:
            rag_examples = rag_examples[:settings.rag_top_k]
            break

    logger.debug(
        "build_semantic_context: Layer 2 rag_examples=%d model=%s",
        len(rag_examples), model_used,
    )

    # ── Layer 3 ───────────────────────────────────────────────────────────────
    # Import here to avoid circular imports — semantic_graph imports nothing
    # from rag_retriever.
    from app.semantic.semantic_graph import get_graph_hints  # noqa: PLC0415

    graph_hints = await get_graph_hints(
        target_table=target_table,
        drift_items=drift_report.drift_items,
        db_conn=db_conn,
    )
    logger.debug(
        "build_semantic_context: Layer 3 graph_hints=%d", len(graph_hints)
    )

    return SemanticContext(
        layer1_overrides=layer1_overrides,
        rag_examples=rag_examples,
        semantic_graph_hints=graph_hints,
        embedding_model_used=model_used,
    )

"""
app/semantic/vector_store.py
─────────────────────────────
pgvector read/write via psycopg3.

Public interface (docs/architecture/guide.md § Semantic Layer Contracts):

    async def write_embedding(embedding, content, record_type, metadata, db_conn) -> None
    async def search_similar(embedding, record_type_filter, top_k, db_conn) -> list[dict]

Rules:
- All vector reads/writes go through this module — no raw pgvector SQL in node files.
- record_type values: DRIFT_EVENT | SCHEMA_SNAPSHOT | DLQ_RECORD | VALIDATED_DDL
- Write failures are caught and logged — never raised out of MemoryAgent.
- Cosine similarity only — <=> operator (lower = more similar).
- Use 1 - (embedding <=> query) for similarity score (higher = more similar).
- Never use <-> (L2) or <#> (inner product).
- Vector dimension is always 768.
"""

from __future__ import annotations

import json
import logging

from psycopg import AsyncConnection

from app.observability import tracing

logger = logging.getLogger(__name__)

# Valid record_type values — enforced at write time.
VALID_RECORD_TYPES = frozenset({
    "DRIFT_EVENT",
    "SCHEMA_SNAPSHOT",
    "DLQ_RECORD",
    "VALIDATED_DDL",
})


async def write_embedding(
    embedding: list[float],
    content: str,
    record_type: str,
    metadata: dict,
    db_conn: AsyncConnection,
) -> None:
    """Write a vector embedding record to vector_drift_memory.

    Args:
        embedding:   768-dim float list.
        content:     The text that was embedded.
        record_type: One of DRIFT_EVENT | SCHEMA_SNAPSHOT | DLQ_RECORD | VALIDATED_DDL.
        metadata:    Arbitrary JSONB metadata dict.
        db_conn:     Open psycopg3 AsyncConnection.

    Note:
        Write failures are caught and logged — callers (MemoryAgent) must not
        let a failed write block the HTTP response.
    """
    if record_type not in VALID_RECORD_TYPES:
        logger.warning(
            "write_embedding: unknown record_type %r — skipping write", record_type
        )
        return

    if len(embedding) != 768:
        logger.error(
            "write_embedding: expected 768-dim vector, got %d — skipping write",
            len(embedding),
        )
        return

    try:
        await db_conn.execute(
            """
            INSERT INTO vector_drift_memory
                (embedding, content, record_type, metadata)
            VALUES
                (%s::vector, %s, %s, %s)
            """,
            (embedding, content, record_type, json.dumps(metadata)),
        )
        logger.debug("write_embedding: wrote %s record", record_type)
        tracing.record_store_write(True)
    except Exception as exc:
        logger.error("write_embedding: failed to write %s record: %s", record_type, exc)
        tracing.record_store_write(False)


async def search_similar(
    embedding: list[float],
    record_type_filter: str | None,
    top_k: int,
    db_conn: AsyncConnection,
) -> list[dict]:
    """Query vector_drift_memory for the top-K most similar records.

    Uses cosine distance (<=> operator). Returns results ordered by
    similarity score descending (most similar first).

    SQL (docs/architecture/guide.md § Semantic Layer Contracts):
        SELECT content, record_type, metadata,
               1 - (embedding <=> $1::vector) AS similarity_score
        FROM vector_drift_memory
        WHERE ($2::text IS NULL OR record_type = $2)
        ORDER BY embedding <=> $1::vector
        LIMIT $3;

    Args:
        embedding:           768-dim query vector.
        record_type_filter:  If set, restrict results to this record_type.
        top_k:               Maximum number of results to return.
        db_conn:             Open psycopg3 AsyncConnection.

    Returns:
        List of dicts with keys: content, record_type, metadata, similarity_score.
        Returns empty list on error.
    """
    if len(embedding) != 768:
        logger.error(
            "search_similar: expected 768-dim query vector, got %d — returning empty",
            len(embedding),
        )
        return []

    try:
        cur = await db_conn.execute(
            """
            SELECT content,
                   record_type,
                   metadata,
                   1 - (embedding <=> %s::vector) AS similarity_score
            FROM vector_drift_memory
            WHERE (%s::text IS NULL OR record_type = %s)
            ORDER BY embedding <=> %s::vector
            LIMIT %s
            """,
            (embedding, record_type_filter, record_type_filter, embedding, top_k),
        )
        rows = await cur.fetchall()
        results = [
            {
                "content":          row[0],
                "record_type":      row[1],
                "metadata":         row[2],
                "similarity_score": float(row[3]),
            }
            for row in rows
        ]
        logger.debug(
            "search_similar: returned %d results (filter=%s)", len(results), record_type_filter
        )
        return results
    except Exception as exc:
        logger.error("search_similar: query failed: %s", exc)
        return []


async def write_semantic_graph_entry(
    source_table: str,
    source_column: str,
    related_table: str,
    related_column: str,
    relationship_type: str,
    confidence: float,
    embedding: list[float],
    db_conn: AsyncConnection,
) -> None:
    """Write a cross-table relationship entry to vector_semantic_graph.

    Only called by MemoryAgent (memory_node.py). No other module writes here.

    Args:
        source_table:      Table containing the source column.
        source_column:     Column being analysed.
        related_table:     Inferred related table.
        related_column:    Inferred related column.
        relationship_type: INFERRED_FK | NAMING_PATTERN | SHARED_PREFIX
        confidence:        0.0–1.0 confidence score.
        embedding:         768-dim embedding of the relationship description.
        db_conn:           Open psycopg3 AsyncConnection.
    """
    if len(embedding) != 768:
        logger.error(
            "write_semantic_graph_entry: expected 768-dim vector, got %d — skipping",
            len(embedding),
        )
        return

    try:
        await db_conn.execute(
            """
            INSERT INTO vector_semantic_graph
                (source_table, source_column, related_table, related_column,
                 relationship_type, confidence, embedding)
            VALUES
                (%s, %s, %s, %s, %s, %s, %s::vector)
            """,
            (source_table, source_column, related_table, related_column,
             relationship_type, confidence, embedding),
        )
        logger.debug(
            "write_semantic_graph_entry: %s.%s → %s.%s (%s, conf=%.2f)",
            source_table, source_column, related_table, related_column,
            relationship_type, confidence,
        )
        tracing.record_store_write(True)
    except Exception as exc:
        logger.error("write_semantic_graph_entry: failed: %s", exc)
        tracing.record_store_write(False)

"""
app/semantic/semantic_graph.py
────────────────────────────────
Cross-table relationship inference and vector_semantic_graph queries.

Rules (docs/architecture/guide.md § SemanticAnalysisAgent Node):
- Query vector_semantic_graph for source_table = target_table OR
  related_table = target_table.
- Also check FK candidates: if any drift column ends with _id, query for
  tables where a column named 'id' exists.  Candidate schemas are read through
  the Redis schema cache (app/cache/schema_cache.py); this module is its only
  reader.
- Return list[GraphHint] — empty list if none found.
- Do NOT write to vector_semantic_graph here — writing is MemoryAgent's job.
- All DB access parameterized — no f-strings with values.
- Driver: psycopg3 — use execute() + fetchall() / fetchone(), not fetch()/fetchrow().
"""

from __future__ import annotations

import logging

from psycopg import AsyncConnection

from app.cache.schema_cache import get_schema, set_schema
from app.inspector.catalog import get_columns
from app.inspector.drift import DriftItem

logger = logging.getLogger(__name__)

from app.semantic.rag_retriever import GraphHint


async def _column_types(table_name: str, db_conn: AsyncConnection) -> dict[str, str]:
    """Cache-aside ``{column_name: data_type}``; empty if the table does not exist."""
    cached = await get_schema(table_name)
    if cached is not None:
        return cached
    columns = {
        c.column_name: c.data_type for c in await get_columns(table_name, db_conn)
    }
    await set_schema(table_name, columns)  # an empty map is not stored
    return columns


async def get_graph_hints(
    target_table: str,
    drift_items: list[DriftItem],
    db_conn: AsyncConnection,
) -> list[GraphHint]:
    """Retrieve cross-table relationship hints for *target_table*."""
    hints: list[GraphHint] = []
    seen: set[tuple] = set()

    # ── Query 1 — direct graph entries ───────────────────────────────────────
    try:
        cur = await db_conn.execute(
            """
            SELECT source_table, source_column, related_table, related_column,
                   relationship_type, confidence
            FROM vector_semantic_graph
            WHERE source_table  = %s
               OR related_table = %s
            ORDER BY confidence DESC
            """,
            (target_table, target_table),
        )
        rows = await cur.fetchall()
        for row in rows:
            key = (row[0], row[1], row[2], row[3])
            if key not in seen:
                seen.add(key)
                hints.append(GraphHint(
                    source_table=row[0],
                    source_column=row[1],
                    related_table=row[2],
                    related_column=row[3],
                    relationship_type=row[4],
                    confidence=float(row[5]),
                ))
        logger.debug("get_graph_hints: %d direct hints for %s", len(hints), target_table)
    except Exception as exc:
        logger.error("get_graph_hints: direct query failed: %s", exc)

    # ── Query 2 — FK candidates via _id suffix ────────────────────────────────
    fk_candidate_cols = [
        item.column_name for item in drift_items
        if item.column_name.lower().endswith("_id")
    ]

    for col_name in fk_candidate_cols:
        base = col_name[:-3]  # strip '_id'
        candidate_tables = [base, base + "s", base + "es"]

        for candidate_table in candidate_tables:
            # Self-referential guard (mandatory, docs/architecture/guide.md § SemanticAnalysisAgent Node):
            # Every bootstrapped table has an `id` PK — without this guard,
            # e.g. orders.order_id produces a false-positive INFERRED_FK
            # back to orders.id (same table).
            if candidate_table == target_table:
                continue

            key = (target_table, col_name, candidate_table, "id")
            if key in seen:
                continue
            try:
                if "id" in await _column_types(candidate_table, db_conn):
                    seen.add(key)
                    hints.append(GraphHint(
                        source_table=target_table,
                        source_column=col_name,
                        related_table=candidate_table,
                        related_column="id",
                        relationship_type="INFERRED_FK",
                        confidence=0.75,
                    ))
                    logger.debug(
                        "get_graph_hints: FK candidate %s.%s → %s.id",
                        target_table, col_name, candidate_table,
                    )
            except Exception as exc:
                logger.error(
                    "get_graph_hints: FK candidate query failed for %s: %s",
                    candidate_table, exc,
                )

    # Self-referential guard at return point (mandatory, docs/architecture/guide.md § SemanticAnalysisAgent Node):
    # Filter out any hints where source_table == related_table regardless
    # of how they were produced (direct query or FK heuristic).
    hints = [h for h in hints if h.source_table != h.related_table]

    hints.sort(key=lambda h: h.confidence, reverse=True)
    return hints


async def infer_shared_prefix_hints(
    target_table: str,
    db_conn: AsyncConnection,
) -> list[GraphHint]:
    """Infer SHARED_PREFIX relationships between tables with common name prefixes."""
    hints: list[GraphHint] = []

    if "_" not in target_table:
        return hints

    prefix = target_table.split("_")[0] + "_"

    try:
        cur = await db_conn.execute(
            """
            SELECT table_name
            FROM information_schema.tables
            WHERE table_schema = 'public'
              AND table_name LIKE %s
              AND table_name != %s
            """,
            (prefix + "%", target_table),
        )
        rows = await cur.fetchall()
        for row in rows:
            related = row[0]
            hints.append(GraphHint(
                source_table=target_table,
                source_column="*",
                related_table=related,
                related_column="*",
                relationship_type="SHARED_PREFIX",
                confidence=0.6,
            ))
    except Exception as exc:
        logger.error("infer_shared_prefix_hints: query failed: %s", exc)

    return hints

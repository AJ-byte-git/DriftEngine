"""
app/graph/nodes/inspector_node.py
──────────────────────────────────
LangGraph node wrapper for InspectorAgent.

Reads from state : payload, target_table
Writes to state  : drift_report

Orchestration:
  1. Acquire DB connection from pool.
  2. Bootstrap user table if it does not exist.
  3. Query live columns via catalog.get_columns().
  4. Build DriftReport via drift.build_drift_report().
  5. Update column_presence_log via presence.update_presence().
  6. After the transaction has committed, write the columns to the schema cache
     (invalidating first if this run created the table).  A rollback therefore
     leaves no entry.  The inspector itself never reads the cache.
"""

import logging

from app.cache.schema_cache import invalidate_schema, set_schema
from app.db.connection import get_connection
from app.graph.state import GraphState
from app.inspector.catalog import bootstrap_user_table, get_columns, table_exists
from app.inspector.drift import build_drift_report
from app.inspector.presence import update_presence

logger = logging.getLogger(__name__)


async def inspector_node(state: GraphState) -> GraphState:
    """Async LangGraph node — InspectorAgent."""
    payload = state["payload"]
    target_table = state["target_table"]

    logger.info("InspectorAgent: inspecting table=%s", target_table)

    async with get_connection() as conn:
        # Step 1 — bootstrap table if absent.
        exists = await table_exists(target_table, conn)
        if not exists:
            logger.info("InspectorAgent: table %r not found — bootstrapping.", target_table)
            await bootstrap_user_table(target_table, conn)

        # Step 2 — fetch live column definitions.
        existing_columns = await get_columns(target_table, conn)

        # Step 3 — build drift report.
        drift_report = build_drift_report(target_table, payload, existing_columns)

        # Step 4 — update column presence log.
        payload_keys = set(payload.keys())
        await update_presence(target_table, payload_keys, existing_columns, conn)

    # Leaving get_connection() committed the transaction (a failure above raises
    # and skips this), so only schema that really exists reaches the cache.
    if not exists:
        await invalidate_schema(target_table)
    await set_schema(
        target_table, {c.column_name: c.data_type for c in existing_columns}
    )

    logger.info(
        "InspectorAgent: done — %d drift items, has_drift=%s",
        len(drift_report.drift_items),
        drift_report.has_drift,
    )

    return {**state, "drift_report": drift_report}

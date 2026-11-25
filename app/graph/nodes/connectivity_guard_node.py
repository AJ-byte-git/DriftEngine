"""
app/graph/nodes/connectivity_guard_node.py
──────────────────────────────────────────
LangGraph node wrapper for the primary connectivity guard — the graph's entry
node (docs/extended-features/plan.md § "New node: connectivity_guard_node.py",
Amendment A6).

Reads from state : target_table, job_id (logging only)
Writes to state  : db_reachable; on failure also terminal_status /
                   terminal_reason

- Primary answers ``SELECT 1`` within ``settings.guard_timeout_s``
      → ``db_reachable=True``; the supervisor continues to ``inspector``.
- Otherwise
      → ``db_reachable=False``, ``terminal_status="DB_UNAVAILABLE"``,
        ``terminal_reason="DB_UNAVAILABLE: ..."``; the supervisor routes
        straight to END (memory and every other node skipped), so no DDL,
        INSERT, DLQ or memory write happens.

Runs before any other node touches the database.  Never raises: an unexpected
error is treated as "unreachable".
"""

from __future__ import annotations

import logging
from datetime import datetime, timezone

from app.config import settings
from app.graph.state import GraphState
from app.resilience.connectivity_guard import check_primary

logger = logging.getLogger(__name__)


async def connectivity_guard_node(state: GraphState) -> GraphState:
    """Async LangGraph node — connectivity guard."""
    timeout_s = float(settings.guard_timeout_s)
    try:
        reachable = await check_primary(timeout_s)
    except Exception as exc:  # noqa: BLE001 — contract: never raise
        logger.warning("connectivity_guard_node: guard error (%s) — treating as unreachable", exc)
        reachable = False

    if reachable:
        return {**state, "db_reachable": True}

    logger.warning(
        "connectivity_guard_node: primary unreachable — ending graph with "
        "DB_UNAVAILABLE. job_id=%s table=%s",
        state.get("job_id"), state.get("target_table"),
    )
    return {
        **state,
        "db_reachable": False,
        "terminal_status": "DB_UNAVAILABLE",
        "terminal_reason": (
            f"DB_UNAVAILABLE: primary did not answer SELECT 1 within {timeout_s:g}s "
            f"(checked at {datetime.now(timezone.utc).isoformat(timespec='seconds')})"
        ),
    }

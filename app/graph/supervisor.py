"""
app/graph/supervisor.py
────────────────────────
LangGraph StateGraph definition for the Autonomous Schema Drift & ETL Migration Engine.

Registers all 8 nodes and wires conditional edges as specified in
docs/architecture/agent-guide.md ## LangGraph Graph Architecture, extended by
docs/extended-features/plan.md (Phase 4, Amendment A6):

    START → connectivity_guard ─┬─ DB_UNAVAILABLE ──────────────────────→ END
                                └─ otherwise → inspector
    inspector  → semantic | ddl | execution | memory (defensive)
    semantic   → ddl
    ddl        → validation | memory   (DDL-level DLQ / PENDING_REVIEW → memory)
    validation → execution | memory
    execution  → memory | healing
    healing    → memory | healing
    memory     → END

`connectivity_guard` is the entry node: it runs `SELECT 1` on the primary
before any other node touches the database.  When the primary is unreachable
the graph ends immediately with terminal_status DB_UNAVAILABLE — memory and
every other node are skipped, so nothing is written.

The supervisor is implemented as conditional edge functions — not as a separate
agent node.  No LLM or DB calls are made here.

Compiled graph is exported as `compiled` and imported by app/workers/graph_worker.py only.
"""

import logging

from langgraph.graph import END, StateGraph

from app.graph.nodes.connectivity_guard_node import connectivity_guard_node
from app.graph.nodes.ddl_node import ddl_node
from app.graph.nodes.execution_node import execution_node
from app.graph.nodes.healing_node import healing_node
from app.graph.nodes.inspector_node import inspector_node
from app.graph.nodes.memory_node import memory_node
from app.graph.nodes.semantic_node import semantic_node
from app.graph.nodes.validation_node import validation_node
from app.graph.state import GraphState
from app.observability.nodes import instrumented

logger = logging.getLogger(__name__)


# ── Conditional edge routing functions ───────────────────────────────────────
# Each function receives the current GraphState and returns the name of the
# next node to execute.  These names must exactly match the node names
# registered via add_node() below.

def route_after_guard(state: GraphState) -> str:
    """Route after the connectivity guard (graph entry node).

    Every TerminalStatus value is handled explicitly:

    - DB_UNAVAILABLE                 → END (primary unreachable; memory and every
                                        other node skipped — Amendment A6)
    - SUCCESS / DLQ / PENDING_REVIEW → inspector (the guard never sets these;
                                        a pre-set value is not a reason to skip
                                        the pipeline)
    - None (normal)                  → inspector
    """
    terminal_status = state.get("terminal_status")

    if terminal_status == "DB_UNAVAILABLE":
        return "end"

    if terminal_status in ("SUCCESS", "DLQ", "PENDING_REVIEW"):
        logger.warning(
            "route_after_guard: unexpected terminal_status=%s at graph entry — "
            "continuing to inspector", terminal_status,
        )
        return "inspector"

    return "inspector"


def route_after_inspector(state: GraphState) -> str:
    """Route after InspectorAgent based on drift types present.

    - All NO_DRIFT          → execution (direct INSERT, no DDL needed)
    - Any NEW_NESTED or
      TYPE_CONFLICT         → semantic (full three-layer analysis before DDL)
    - Only NEW_SCALAR /
      TYPE_WIDENING         → ddl (rule-based path, skip semantic)
    """
    drift_report = state.get("drift_report")

    # Defensive: if InspectorAgent stub hasn't populated drift_report yet,
    # fall through to memory as a safe terminal until Phase 3 is wired.
    if drift_report is None:
        logger.warning("route_after_inspector: drift_report is None — routing to memory")
        return "memory"

    items = drift_report.drift_items  # type: ignore[attr-defined]

    # Import here to avoid a circular import at module load time; DriftType
    # is defined in Phase 3 — the TYPE_CHECKING guard in state.py keeps
    # this import safe until then.
    try:
        from app.inspector.drift import DriftType  # noqa: PLC0415
    except ImportError:
        logger.warning("route_after_inspector: DriftType not yet implemented — routing to memory")
        return "memory"

    if all(i.drift_type == DriftType.NO_DRIFT for i in items):
        return "execution"

    if any(i.drift_type in (DriftType.NEW_NESTED, DriftType.TYPE_CONFLICT) for i in items):
        return "semantic"

    # Only NEW_SCALAR and/or TYPE_WIDENING items remain.
    return "ddl"


def route_after_ddl(state: GraphState) -> str:
    """Route after DDLAgent (master decision 25).

    Every TerminalStatus value is handled explicitly:

    - None                  → validation (normal: proposals, or none needed)
    - DLQ / PENDING_REVIEW  → memory (set by ddl_node: LLM unavailable,
                              LLM_CIRCUIT_OPEN, or a TYPE_CONFLICT whose
                              proposal is already waiting for review — the
                              payload is dead-lettered; validation, execution
                              and healing must not run)
    - DB_UNAVAILABLE        → memory (defensive: the guard normally ends the
                              graph before ddl; memory_node no-ops on it)
    - SUCCESS               → memory, with a WARNING (ddl_node never sets it)
    """
    terminal_status = state.get("terminal_status")

    if terminal_status is None:
        return "validation"

    if terminal_status in ("DLQ", "PENDING_REVIEW"):
        return "memory"

    if terminal_status == "DB_UNAVAILABLE":
        return "memory"

    if terminal_status == "SUCCESS":
        logger.warning(
            "route_after_ddl: unexpected terminal_status=SUCCESS after ddl — routing to memory"
        )
        return "memory"

    logger.warning("route_after_ddl: unknown terminal_status=%r — routing to memory", terminal_status)
    return "memory"


def route_after_validation(state: GraphState) -> str:
    """Route after ValidationAgent.

    - Validation passed  → execution
    - Validation failed  → memory (terminal via DLQ / PENDING_REVIEW)
    """
    validation_result = state.get("validation_result")

    if validation_result is None:
        logger.warning("route_after_validation: validation_result is None — routing to memory")
        return "memory"

    if validation_result.passed:  # type: ignore[attr-defined]
        return "execution"

    return "memory"


def route_after_execution(state: GraphState) -> str:
    """Route after ExecutionAgent.

    - No execution error  → memory (SUCCESS path)
    - Execution error     → healing (self-healing retry loop)
    """
    if state.get("execution_error") is None:
        return "memory"

    return "healing"


def route_after_healing(state: GraphState) -> str:
    """Route after HealingAgent.

    Every TerminalStatus value is handled explicitly:

    - SUCCESS / DLQ / PENDING_REVIEW → memory (run is finished)
    - DB_UNAVAILABLE                 → memory (defensive: the guard normally
                                        routes to END before healing is ever
                                        reached; memory_node no-ops on it)
    - terminal_status is None:
        heal_attempts >= max_retries → memory (DLQ path, set by healing_node)
        otherwise                    → healing (retry)
    """
    from app.config import settings  # noqa: PLC0415

    terminal_status = state.get("terminal_status")

    if terminal_status in ("SUCCESS", "DLQ", "PENDING_REVIEW", "DB_UNAVAILABLE"):
        return "memory"

    if state.get("heal_attempts", 0) >= settings.self_heal_max_retries:
        return "memory"

    return "healing"


# ── Graph construction ────────────────────────────────────────────────────────

def build_graph() -> StateGraph:
    """Construct and return the compiled LangGraph StateGraph.

    Node registration order (agent-guide.md, plus the Phase 4 entry guard):
      connectivity_guard → inspector → semantic → ddl → validation →
      execution → healing → memory
    """
    graph = StateGraph(GraphState)

    # ── Node registration ─────────────────────────────────────────────────────
    # Each node runs inside its span (app/observability/nodes.py).
    for name, node in (
        ("connectivity_guard", connectivity_guard_node),
        ("inspector", inspector_node),
        ("semantic", semantic_node),
        ("ddl", ddl_node),
        ("validation", validation_node),
        ("execution", execution_node),
        ("healing", healing_node),
        ("memory", memory_node),
    ):
        graph.add_node(name, instrumented(name, node))

    # ── Entry point ───────────────────────────────────────────────────────────
    graph.set_entry_point("connectivity_guard")

    # ── Conditional edges ─────────────────────────────────────────────────────
    # DB_UNAVAILABLE ends the graph directly (no memory_node — Amendment A6).
    graph.add_conditional_edges(
        "connectivity_guard",
        route_after_guard,
        {
            "inspector": "inspector",
            "end":       END,
        },
    )

    graph.add_conditional_edges(
        "inspector",
        route_after_inspector,
        {
            "semantic":  "semantic",
            "ddl":       "ddl",
            "execution": "execution",
            "memory":    "memory",   # defensive fallback while stubs are in place
        },
    )

    # semantic always routes to ddl (SemanticContext must be ready before DDL).
    graph.add_edge("semantic", "ddl")

    # ddl → validation normally; a DDL-level terminal outcome (DLQ /
    # PENDING_REVIEW) goes straight to memory (master decision 25).
    graph.add_conditional_edges(
        "ddl",
        route_after_ddl,
        {
            "validation": "validation",
            "memory":     "memory",
        },
    )

    graph.add_conditional_edges(
        "validation",
        route_after_validation,
        {
            "execution": "execution",
            "memory":    "memory",
        },
    )

    graph.add_conditional_edges(
        "execution",
        route_after_execution,
        {
            "memory":  "memory",
            "healing": "healing",
        },
    )

    graph.add_conditional_edges(
        "healing",
        route_after_healing,
        {
            "memory":  "memory",
            "healing": "healing",
        },
    )

    # memory is always terminal — routes to END.
    graph.add_edge("memory", END)

    return graph


# ── Compiled graph (module-level singleton) ───────────────────────────────────
# Imported by app/workers/graph_worker.py.
compiled = build_graph().compile()

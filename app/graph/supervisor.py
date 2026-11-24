"""
app/graph/supervisor.py
────────────────────────
LangGraph StateGraph definition for the Autonomous Schema Drift & ETL Migration Engine.

Registers all 7 agent nodes and wires conditional edges exactly as specified in
AGENT.md ## LangGraph Graph Architecture.

The supervisor is implemented as conditional edge functions — not as a separate
agent node.  No LLM or DB calls are made here.

Compiled graph is exported as `compiled` and imported by app/main.py.
"""

import logging

from langgraph.graph import END, StateGraph

from app.graph.nodes.ddl_node import ddl_node
from app.graph.nodes.execution_node import execution_node
from app.graph.nodes.healing_node import healing_node
from app.graph.nodes.inspector_node import inspector_node
from app.graph.nodes.memory_node import memory_node
from app.graph.nodes.semantic_node import semantic_node
from app.graph.nodes.validation_node import validation_node
from app.graph.state import GraphState

logger = logging.getLogger(__name__)


# ── Conditional edge routing functions ───────────────────────────────────────
# Each function receives the current GraphState and returns the name of the
# next node to execute.  These names must exactly match the node names
# registered via add_node() below.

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

    Node registration order matches AGENT.md:
      inspector → semantic → ddl → validation → execution → healing → memory
    """
    graph = StateGraph(GraphState)

    # ── Node registration ─────────────────────────────────────────────────────
    graph.add_node("inspector", inspector_node)
    graph.add_node("semantic",  semantic_node)
    graph.add_node("ddl",       ddl_node)
    graph.add_node("validation", validation_node)
    graph.add_node("execution", execution_node)
    graph.add_node("healing",   healing_node)
    graph.add_node("memory",    memory_node)

    # ── Entry point ───────────────────────────────────────────────────────────
    graph.set_entry_point("inspector")

    # ── Conditional edges ─────────────────────────────────────────────────────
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

    # ddl always routes to validation.
    graph.add_edge("ddl", "validation")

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
# Imported by app/main.py in Phase 11.1.
compiled = build_graph().compile()

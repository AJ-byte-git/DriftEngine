"""
app/graph/state.py
──────────────────
Single source of truth for the LangGraph graph state.

GraphState is the TypedDict passed through every node in the supervisor graph.
Each node reads only the fields it needs and writes only its own output fields.
No node writes to another node's output fields.

Rules (from AGENT.md ## GraphState Contract):
- every field is initialised by app/workers/graph_worker.initial_state()
- memory_written initialised to False
- source_id / job_id / db_reachable were added by extended-architecture Phase 1
  (docs/extended-features/plan.md § GraphState Extensions).  Every initial state
  must set source_id (default "default"), job_id (a fresh UUID string) and
  db_reachable=False.  connectivity_guard_node (the graph entry node, Phase 4)
  sets it True when the primary answers SELECT 1, or leaves it False and sets
  terminal_status="DB_UNAVAILABLE" (the graph then ends without any write).
- terminal_status is typed as TerminalStatus | None.  Every node/router that
  branches on it must handle all four values explicitly — an unhandled value
  silently skips writes (HANDOFF Entry 16).
- Every node signature: async def node_name(state: GraphState) -> GraphState
"""

from __future__ import annotations

from typing import Any, Literal, TypedDict

# All downstream modules are now fully implemented — import directly.
# LangGraph calls get_type_hints() on GraphState at compile time, so all
# type annotations must be resolvable at runtime (not just under TYPE_CHECKING).
from app.agent.rule_engine import DDLProposal
from app.execution.insert_builder import InsertStatement
from app.execution.query_runner import InsertExecutionError
from app.inspector.drift import DriftReport
from app.semantic.rag_retriever import SemanticContext
from app.validation.syntax import ValidationResult


# Terminal outcome of a graph run.  DB_UNAVAILABLE is set by
# connectivity_guard_node when the primary is unreachable; the graph ends right
# there, so no DDL/INSERT/DLQ/memory write has happened in that case.
TerminalStatus = Literal["SUCCESS", "DLQ", "PENDING_REVIEW", "DB_UNAVAILABLE"]


class GraphState(TypedDict):
    # ── Input ──────────────────────────────────────────────────────────────────
    payload: dict
    target_table: str
    source_id: str          # ingestion source (X-Source-ID header; "default" until Phase 2)
    job_id: str             # UUID assigned at enqueue time; flows through the graph for tracing

    # ── Connectivity guard output ──────────────────────────────────────────────
    db_reachable: bool      # False at init; set by connectivity_guard_node (graph entry)

    # ── InspectorAgent output ──────────────────────────────────────────────────
    drift_report: DriftReport | None

    # ── SemanticAnalysisAgent output ───────────────────────────────────────────
    semantic_context: SemanticContext | None

    # ── DDLAgent output ────────────────────────────────────────────────────────
    ddl_proposal: list[DDLProposal] | None

    # ── ValidationAgent output ─────────────────────────────────────────────────
    validation_result: ValidationResult | None

    # ── ExecutionAgent output ──────────────────────────────────────────────────
    insert_statement: InsertStatement | None
    execution_error: InsertExecutionError | None

    # ── HealingAgent state ─────────────────────────────────────────────────────
    heal_attempts: int
    last_heal_sql: str | None

    # ── MemoryAgent ────────────────────────────────────────────────────────────
    memory_written: bool

    # ── Terminal ───────────────────────────────────────────────────────────────
    terminal_status: TerminalStatus | None
    terminal_reason: str | None

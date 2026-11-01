"""
app/graph/state.py
──────────────────
Single source of truth for the LangGraph graph state.

GraphState is the TypedDict passed through every node in the supervisor graph.
Each node reads only the fields it needs and writes only its own output fields.
No node writes to another node's output fields.

Rules (from AGENT.md ## GraphState Contract):
- heal_attempts initialised to 0 in app/main.py before graph.invoke()
- memory_written initialised to False
- Every node signature: async def node_name(state: GraphState) -> GraphState
"""

from __future__ import annotations

from typing import Any, TypedDict

# All downstream modules are now fully implemented — import directly.
# LangGraph calls get_type_hints() on GraphState at compile time, so all
# type annotations must be resolvable at runtime (not just under TYPE_CHECKING).
from app.agent.rule_engine import DDLProposal
from app.execution.insert_builder import InsertStatement
from app.execution.query_runner import InsertExecutionError
from app.inspector.drift import DriftReport
from app.semantic.rag_retriever import SemanticContext
from app.validation.syntax import ValidationResult


class GraphState(TypedDict):
    # ── Input ──────────────────────────────────────────────────────────────────
    payload: dict
    target_table: str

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
    terminal_status: str | None   # "SUCCESS" | "DLQ" | "PENDING_REVIEW"
    terminal_reason: str | None

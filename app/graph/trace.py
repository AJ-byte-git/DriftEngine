"""
app/graph/trace.py
──────────────────
Turns a final GraphState into the ingest result: the body of ``POST /ingest/sync``,
of ``GET /jobs/{job_id}/result``, and of ``ingestion_jobs.result``.

Imported by the worker (which builds the result) and by the API (which returns it).
It must not import the compiled graph.
"""

from __future__ import annotations

from pydantic import BaseModel

from app.graph.state import TerminalStatus


class IngestResponse(BaseModel):
    """Result of one ingestion job."""

    status: str
    table: str
    # One of SUCCESS | DLQ | PENDING_REVIEW | DB_UNAVAILABLE (or None if the
    # graph ended without a terminal outcome).
    terminal_status: TerminalStatus | None = None
    terminal_reason: str | None = None

    # ── Execution trace ───────────────────────────────────────────────────────
    # Serialised snapshots of intermediate GraphState fields.
    # None means that node did not run for this ingestion, or did nothing (execution of a
    # TYPE_CONFLICT: the proposal in trace_ddl was recorded for review, not run).
    trace_inspector: dict | None = None      # drift_report summary
    trace_semantic: dict | None = None       # semantic_context summary
    trace_ddl: list[dict] | None = None      # ddl_proposal list
    trace_validation: dict | None = None     # validation_result
    trace_execution: dict | None = None      # insert_statement + execution_error
    trace_healing: dict | None = None        # heal_attempts + last_heal_sql
    trace_memory: dict | None = None         # memory_written


def build_result(table: str, state: dict) -> dict:
    """The JSON-ready result body for *state* (every ``trace_*`` key present)."""
    return IngestResponse(
        status="ok",
        table=table,
        terminal_status=state.get("terminal_status"),
        terminal_reason=state.get("terminal_reason"),
        trace_inspector=_serialise_inspector(state),
        trace_semantic=_serialise_semantic(state),
        trace_ddl=_serialise_ddl(state),
        trace_validation=_serialise_validation(state),
        trace_execution=_serialise_execution(state),
        trace_healing=_serialise_healing(state),
        trace_memory=_serialise_memory(state),
    ).model_dump(mode="json")


# ── Trace serialisers ─────────────────────────────────────────────────────────

def _serialise_inspector(state: dict) -> dict | None:
    """Serialise DriftReport → plain dict."""
    report = state.get("drift_report")
    if report is None:
        return None
    return {
        "target_table": report.target_table,
        "has_drift": report.has_drift,
        "drift_items": [
            {
                "column_name": item.column_name,
                "drift_type": item.drift_type.value,
                "inferred_pg_type": item.inferred_pg_type,
                "existing_pg_type": item.existing_pg_type,
                "value_sample": item.value_sample,
            }
            for item in report.drift_items
        ],
    }


def _serialise_semantic(state: dict) -> dict | None:
    """Serialise SemanticContext → plain dict."""
    ctx = state.get("semantic_context")
    if ctx is None:
        return None
    return {
        "layer1_overrides": ctx.layer1_overrides,
        "rag_examples_count": len(ctx.rag_examples),
        "rag_examples": [
            {
                "content": ex.content,
                "record_type": ex.record_type,
                "similarity_score": round(ex.similarity_score, 4),
            }
            for ex in ctx.rag_examples
        ],
        "graph_hints_count": len(ctx.semantic_graph_hints),
        "graph_hints": [
            {
                "source_table": h.source_table,
                "source_column": h.source_column,
                "related_table": h.related_table,
                "related_column": h.related_column,
                "relationship_type": h.relationship_type,
                "confidence": round(h.confidence, 3),
            }
            for h in ctx.semantic_graph_hints
        ],
        "embedding_model_used": ctx.embedding_model_used,
    }


def _serialise_ddl(state: dict) -> list[dict] | None:
    """Serialise list[DDLProposal] → list of plain dicts."""
    proposals = state.get("ddl_proposal")
    if not proposals:
        return None
    return [
        {
            "column_name": p.column_name,
            "ddl_statement": p.ddl_statement,
            "drift_type_label": p.drift_type_label,
            "llm_generated": p.llm_generated,
            "requires_human_review": p.requires_human_review,
            "rag_context_used": p.rag_context_used,
        }
        for p in proposals
    ]


def _serialise_validation(state: dict) -> dict | None:
    """Serialise ValidationResult → plain dict."""
    result = state.get("validation_result")
    if result is None:
        return None
    return {
        "passed": result.passed,
        "failure_reason": result.failure_reason,
        "failure_stage": result.failure_stage,
    }


def _serialise_execution(state: dict) -> dict | None:
    """Serialise InsertStatement + InsertExecutionError → plain dict."""
    insert = state.get("insert_statement")
    error = state.get("execution_error")
    if insert is None and error is None:
        return None
    return {
        "sql": insert.sql if insert else None,
        "bound_values_count": len(insert.bound_values) if insert else None,
        "error": {
            "message": error.message,
            "pg_error_message": error.pg_error_message,
        } if error else None,
    }


def _serialise_healing(state: dict) -> dict | None:
    """Serialise healing state → plain dict."""
    attempts = state.get("heal_attempts", 0)
    last_sql = state.get("last_heal_sql")
    if attempts == 0 and last_sql is None:
        return None
    return {
        "heal_attempts": attempts,
        "last_heal_sql": last_sql,
    }


def _serialise_memory(state: dict) -> dict | None:
    """Serialise memory_written → plain dict."""
    written = state.get("memory_written")
    if written is None:
        return None
    return {"memory_written": written}

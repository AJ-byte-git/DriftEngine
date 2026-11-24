"""
app/main.py
───────────
FastAPI application entrypoint.

Responsibilities:
- Define the FastAPI app instance with a lifespan context manager.
- On startup: initialise the psycopg3 connection pool and bootstrap system tables.
- On shutdown: drain and close the connection pool.
- Expose the POST /ingest webhook route — routes payloads through the full
  LangGraph supervisor graph inside the per-table FCFS lock scope.
"""

import logging
from contextlib import asynccontextmanager
from typing import Any, AsyncGenerator
from uuid import uuid4

from fastapi import FastAPI, HTTPException, status
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse
from pydantic import BaseModel

from app.cache import close_redis, ping_redis
from app.db.connection import close_pool, get_connection, init_pool
from app.db.metadata_tables import bootstrap_metadata_tables
from app.graph.state import TerminalStatus
from app.graph.supervisor import compiled
from app.queue.fcfs import table_lock

logger = logging.getLogger(__name__)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s  %(levelname)-8s  %(name)s — %(message)s",
)


# ── Lifespan ──────────────────────────────────────────────────────────────────

@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncGenerator[None, None]:
    """Manage application startup and shutdown.

    Startup:
      1. Initialise the psycopg3 async connection pool.
      2. Bootstrap all system metadata tables (idempotent).
      3. Ping Redis.  Redis is NOT on the critical write path (CAP table in
         docs/extended-features/plan.md), so an unreachable Redis only logs a
         warning — the app still starts.

    Shutdown:
      1. Close the Redis client.
      2. Drain and close the connection pools.
    """
    logger.info("Application startup: initialising connection pool.")
    await init_pool()

    logger.info("Application startup: bootstrapping metadata tables.")
    async with get_connection() as conn:
        await bootstrap_metadata_tables(conn)

    if await ping_redis():
        logger.info("Application startup: Redis reachable.")
    else:
        logger.warning(
            "Application startup: Redis unreachable — continuing without it "
            "(cache, rate limiting and job queue unavailable)."
        )

    logger.info("Application ready.")
    yield

    logger.info("Application shutdown: closing Redis client and connection pools.")
    await close_redis()
    await close_pool()
    logger.info("Shutdown complete.")


# ── App instance ──────────────────────────────────────────────────────────────

app = FastAPI(
    title="Autonomous Schema Drift & ETL Migration Engine",
    description=(
        "Self-healing agentic ETL system powered by a LangGraph supervisor graph, "
        "pgvector RAG memory, and three-layer semantic analysis."
    ),
    version="0.1.0",
    lifespan=lifespan,
)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["http://localhost:9999"],
    allow_credentials=True,
    allow_methods=["GET", "POST", "PATCH"],
    allow_headers=["*"],
)

from app.routers.dashboard import router as dashboard_router  # noqa: E402
app.include_router(dashboard_router, prefix="/dashboard", tags=["dashboard"])


# ── Request / Response models ─────────────────────────────────────────────────

class IngestRequest(BaseModel):
    """Incoming JSON payload for the /ingest endpoint.

    Fields:
        table:   Target PostgreSQL table name.
        payload: Arbitrary JSON record to ingest.
    """

    table: str
    payload: dict[str, Any]


class IngestResponse(BaseModel):
    """Response returned after successful ingestion processing."""

    status: str
    table: str
    # One of SUCCESS | DLQ | PENDING_REVIEW | DB_UNAVAILABLE (or None if the
    # graph ended without a terminal outcome).
    terminal_status: TerminalStatus | None = None
    terminal_reason: str | None = None

    # ── Execution trace ───────────────────────────────────────────────────────
    # Serialised snapshots of intermediate GraphState fields.
    # None means that node did not run for this ingestion.
    trace_inspector: dict | None = None      # drift_report summary
    trace_semantic: dict | None = None       # semantic_context summary
    trace_ddl: list[dict] | None = None      # ddl_proposal list
    trace_validation: dict | None = None     # validation_result
    trace_execution: dict | None = None      # insert_statement + execution_error
    trace_healing: dict | None = None        # heal_attempts + last_heal_sql
    trace_memory: dict | None = None         # memory_written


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


# ── Routes ────────────────────────────────────────────────────────────────────

@app.post(
    "/ingest",
    response_model=IngestResponse,
    status_code=status.HTTP_200_OK,
    summary="Ingest a JSON payload",
    description=(
        "Accepts a JSON payload and routes it through the LangGraph supervisor graph. "
        "Schema drift is detected, DDL generated, validated, executed, and the outcome "
        "written to pgvector memory — all within a single graph invocation."
    ),
)
async def ingest(request: IngestRequest) -> IngestResponse:
    """POST /ingest — main webhook entry point.

    Acquires the per-table FCFS lock before invoking the graph so that
    concurrent requests for the same table are serialized across the
    DDL-critical path (InspectorAgent → DDL → Validation → DDL execution).

    The INSERT execution happens inside the graph but after the lock is
    conceptually released (the graph handles this internally via execution_node).
    """
    if not request.table or not request.table.strip():
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
            detail="Field 'table' must be a non-empty string.",
        )

    if not request.payload:
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
            detail="Field 'payload' must be a non-empty object.",
        )

    logger.info(
        "Received ingest request — table=%s keys=%s",
        request.table,
        list(request.payload.keys()),
    )

    # Build the initial GraphState — every field must be present.
    initial_state = {
        "payload":           request.payload,
        "target_table":      request.table,
        "source_id":         "default",      # Phase 2 takes this from X-Source-ID
        "job_id":            str(uuid4()),
        "db_reachable":      False,          # set True by connectivity_guard_node (Phase 4)
        "drift_report":      None,
        "semantic_context":  None,
        "ddl_proposal":      None,
        "validation_result": None,
        "insert_statement":  None,
        "execution_error":   None,
        "heal_attempts":     0,
        "last_heal_sql":     None,
        "memory_written":    False,
        "terminal_status":   None,
        "terminal_reason":   None,
    }

    # Acquire the per-table FCFS lock for the DDL-critical path.
    async with table_lock(request.table):
        final_state = await compiled.ainvoke(initial_state)

    logger.info(
        "Ingest complete — table=%s terminal_status=%s",
        request.table,
        final_state.get("terminal_status"),
    )

    return IngestResponse(
        status="ok",
        table=request.table,
        terminal_status=final_state.get("terminal_status"),
        terminal_reason=final_state.get("terminal_reason"),
        trace_inspector=_serialise_inspector(final_state),
        trace_semantic=_serialise_semantic(final_state),
        trace_ddl=_serialise_ddl(final_state),
        trace_validation=_serialise_validation(final_state),
        trace_execution=_serialise_execution(final_state),
        trace_healing=_serialise_healing(final_state),
        trace_memory=_serialise_memory(final_state),
    )


@app.get("/health", summary="Health check")
async def health() -> JSONResponse:
    """GET /health — liveness probe for Docker healthcheck and load balancers."""
    return JSONResponse(content={"status": "ok"})

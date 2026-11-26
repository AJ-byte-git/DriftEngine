"""
app/main.py
───────────
FastAPI application entrypoint.

Responsibilities:
- Define the FastAPI app instance with a lifespan context manager.
- On startup: initialise the psycopg3 connection pool and bootstrap system tables.
- On shutdown: drain and close the connection pool.
- Expose the POST /ingest webhook route.  Pipeline (docs/extended-features/plan.md,
  Phase 2 — every gateway step runs BEFORE the per-table FCFS lock):
    1. source + normalize  (X-Source-ID, adapter, schema normalizer)  400 / 422 / 501
    2. rate limit per source_id                                        429
    3. request idempotency (only with X-Idempotency-Key)               replay / 409 / 422
    4. backpressure                                                    503
    5. FCFS lock + LangGraph supervisor graph
    6. store the idempotency result (when a key was given)
"""

import dataclasses
import logging
from contextlib import asynccontextmanager
from typing import Annotated, Any, AsyncGenerator
from uuid import uuid4

from fastapi import FastAPI, Header, HTTPException, Request, status
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse
from pydantic import BaseModel

from app.cache import close_redis, ping_redis
from app.db.connection import close_pool, get_connection, init_pool
from app.db.metadata_tables import bootstrap_metadata_tables
from app.gateway.backpressure import check_backpressure
from app.gateway.idempotency import REPLAY_HEADER, request_dedup
from app.gateway.rate_limiter import check_rate_limit
from app.graph.state import TerminalStatus
from app.graph.supervisor import compiled
from app.ingestion import schema_normalizer, source_router
from app.ingestion.errors import IngestionError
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
    # Gateway response headers the dashboard's JS must be able to read cross-origin.
    expose_headers=["Retry-After", "Idempotent-Replayed"],
)

from app.routers.dashboard import router as dashboard_router  # noqa: E402
app.include_router(dashboard_router, prefix="/dashboard", tags=["dashboard"])


# ── Request / Response models ─────────────────────────────────────────────────

class IngestRequest(BaseModel):
    """Incoming JSON payload for the /ingest endpoint (``flat_json`` source shape).

    The route reads the raw body (so source adapters can parse other shapes);
    this model documents the default shape in OpenAPI.

    Fields:
        table:     Target PostgreSQL table name (letters, digits, underscores).
        payload:   Non-empty JSON object to ingest.
        source_id: Optional source identifier (1-64 chars of ``[A-Za-z0-9_.-]``);
                   the ``X-Source-ID`` header takes precedence.  Default ``"default"``.
    """

    table: str
    payload: dict[str, Any]
    source_id: str | None = None


class ErrorResponse(BaseModel):
    """Body of every gateway rejection (same shape as FastAPI's own errors)."""

    detail: str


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

_RETRY_AFTER_HEADER = {
    "Retry-After": {
        "description": "Seconds to wait before retrying.",
        "schema": {"type": "integer"},
    }
}

_INGEST_RESPONSES: dict[int | str, dict[str, Any]] = {
    200: {
        "description": (
            "Processed (see terminal_status).  A replay of an earlier request with the "
            "same X-Idempotency-Key returns the stored body with "
            "`Idempotent-Replayed: true`."
        ),
        "headers": {
            REPLAY_HEADER: {
                "description": "`true` when this is a replay of a stored response.",
                "schema": {"type": "string", "enum": ["true"]},
            }
        },
    },
    400: {
        "model": ErrorResponse,
        "description": (
            "Malformed JSON body, invalid `source_id` / `X-Source-ID` "
            "(1-64 chars of `[A-Za-z0-9_.-]`), or invalid `X-Idempotency-Key` "
            "(1-255 printable ASCII characters)."
        ),
    },
    409: {
        "model": ErrorResponse,
        "description": "A request with the same `X-Idempotency-Key` is still being processed.",
        "headers": _RETRY_AFTER_HEADER,
    },
    422: {
        "model": ErrorResponse,
        "description": (
            "Missing or invalid `table` (must be a safe SQL identifier) or `payload` "
            "(must be a non-empty object), or the `X-Idempotency-Key` was already "
            "used with a different request."
        ),
    },
    429: {
        "model": ErrorResponse,
        "description": "Rate limit exceeded for this source (100/minute and 20 per 10 s by default).",
        "headers": _RETRY_AFTER_HEADER,
    },
    501: {
        "model": ErrorResponse,
        "description": "The adapter configured for this source is not implemented.",
    },
    503: {
        "model": ErrorResponse,
        "description": "The ingestion queue is at capacity.  `Retry-After: 30`.",
        "headers": _RETRY_AFTER_HEADER,
    },
}


@app.post(
    "/ingest",
    response_model=IngestResponse,
    status_code=status.HTTP_200_OK,
    summary="Ingest a JSON payload",
    description=(
        "Accepts a JSON payload and routes it through the LangGraph supervisor graph. "
        "Schema drift is detected, DDL generated, validated, executed, and the outcome "
        "written to pgvector memory — all within a single graph invocation.\n\n"
        "**Body** (default `flat_json` shape): `{\"table\": \"orders\", \"payload\": {...}}`, "
        "optionally with `source_id`.\n\n"
        "**Headers**\n"
        "- `X-Source-ID` — identifies the sending source (rate limiting, adapter choice). "
        "Falls back to `source_id` in the body, then `default`.\n"
        "- `X-Idempotency-Key` — optional.  Retrying with the same key never processes the "
        "payload twice: a finished request is replayed (`Idempotent-Replayed: true`), one "
        "still running gets 409, and reusing the key with a different body gets 422.  "
        "Results with `terminal_status: DB_UNAVAILABLE` and 5xx errors are not stored, so "
        "they can be retried.\n\n"
        "**Pipeline order:** normalize → rate limit → request idempotency → backpressure → "
        "per-table FCFS lock + graph."
    ),
    responses=_INGEST_RESPONSES,
    openapi_extra={
        "requestBody": {
            "required": True,
            "content": {"application/json": {"schema": IngestRequest.model_json_schema()}},
        }
    },
)
async def ingest(
    request: Request,
    x_source_id: Annotated[
        str | None,
        Header(
            alias="X-Source-ID",
            description=(
                "Source identifier: 1-64 characters from `[A-Za-z0-9_.-]`.  "
                "Overrides `source_id` in the body; default `default`."
            ),
        ),
    ] = None,
    x_idempotency_key: Annotated[
        str | None,
        Header(
            alias="X-Idempotency-Key",
            description=(
                "Optional client-chosen key (1-255 printable ASCII characters), "
                "scoped per source, for safely retrying this request."
            ),
        ),
    ] = None,
) -> IngestResponse | JSONResponse:
    """POST /ingest — main webhook entry point.

    Gateway steps 1-4 (normalize, rate limit, idempotency, backpressure) run
    before the per-table FCFS lock.  The lock then serializes the DDL-critical
    path (InspectorAgent → DDL → Validation → DDL execution) for concurrent
    requests to the same table.  The INSERT execution happens inside the graph
    but after the lock is conceptually released (the graph handles this
    internally via execution_node).
    """
    # ── 1. Source + normalize ─────────────────────────────────────────────────
    raw_body = await request.body()
    try:
        source_id = source_router.resolve_source_id(raw_body, x_source_id)
        normalized = source_router.select_adapter(source_id).normalize(raw_body)
        normalized = schema_normalizer.validate(
            dataclasses.replace(normalized, source_id=source_id)
        )
    except IngestionError as exc:
        raise HTTPException(status_code=exc.status_code, detail=exc.detail) from exc

    table = normalized.target_table
    payload = normalized.payload

    # ── 2. Rate limit (429) ───────────────────────────────────────────────────
    await check_rate_limit(source_id)

    # ── 3. Request idempotency (replay / 409 / 422) ───────────────────────────
    dedup = await request_dedup(source_id, x_idempotency_key, table, payload)
    if dedup.replay is not None:
        logger.info(
            "Ingest replay — source_id=%s table=%s (X-Idempotency-Key)", source_id, table
        )
        return JSONResponse(
            content=dedup.replay.body,
            status_code=dedup.replay.status_code,
            headers={REPLAY_HEADER: "true"},
        )

    logger.info(
        "Received ingest request — source_id=%s table=%s keys=%s",
        source_id, table, list(payload.keys()),
    )

    try:
        # ── 4. Backpressure (503) ─────────────────────────────────────────────
        await check_backpressure()

        # Build the initial GraphState — every field must be present.
        initial_state = {
            "payload":           payload,
            "target_table":      table,
            "source_id":         source_id,
            "job_id":            str(uuid4()),
            "db_reachable":      False,      # set True by connectivity_guard_node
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

        # ── 5. Per-table FCFS lock + graph ────────────────────────────────────
        async with table_lock(table):
            final_state = await compiled.ainvoke(initial_state)

        logger.info(
            "Ingest complete — source_id=%s table=%s terminal_status=%s",
            source_id, table, final_state.get("terminal_status"),
        )

        response = IngestResponse(
            status="ok",
            table=table,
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
    except BaseException:
        # Backpressure 503, an unexpected exception or a cancelled request:
        # clear the in-flight marker so the client can retry with the same key.
        await dedup.release()
        raise

    # ── 6. Store the idempotency result ───────────────────────────────────────
    await dedup.complete(status.HTTP_200_OK, response.model_dump(mode="json"))
    return response


@app.get("/health", summary="Health check")
async def health() -> JSONResponse:
    """GET /health — liveness probe for Docker healthcheck and load balancers."""
    return JSONResponse(content={"status": "ok"})

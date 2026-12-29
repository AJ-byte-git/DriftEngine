"""
app/main.py
───────────
FastAPI application entrypoint.

Responsibilities:
- Define the FastAPI app instance with a lifespan context manager.
- On startup: initialise the psycopg3 connection pool and bootstrap system tables.
- On shutdown: drain and close the connection pool.
- Expose the ingestion routes.  Both run the same gateway pipeline
  (docs/extended-features/plan.md, Phases 2 and 3) and only *enqueue*; the graph runs
  in the worker process (app/workers):
    0. Content-Type must be application/json                           415
    1. source + normalize  (X-Source-ID, adapter, schema normalizer)  400 / 422
    2. rate limit per source_id                                        429
    3. request idempotency (only with X-Idempotency-Key)               replay / 409 / 422
    4. backpressure                                                    503
    5. enqueue on the worker stream of the target table                503
  POST /ingest then returns 202 + job_id.  POST /ingest/sync waits for the job and
  returns its result, or 504 + job_id if that takes too long.
"""

import asyncio
import dataclasses
import logging
from contextlib import asynccontextmanager
from typing import Annotated, Any, AsyncGenerator
from uuid import uuid4

from fastapi import FastAPI, Header, HTTPException, Request, status
from fastapi.middleware.cors import CORSMiddleware
from fastapi.middleware.trustedhost import TrustedHostMiddleware
from fastapi.responses import JSONResponse
from pydantic import BaseModel

from app.cache import close_redis, ping_redis
from app.config import settings
from app.db.connection import close_pool, get_connection, init_pool
from app.db.metadata_tables import bootstrap_metadata_tables
from app.gateway.backpressure import check_backpressure
from app.gateway.idempotency import REPLAY_HEADER, request_dedup
from app.gateway.rate_limiter import check_rate_limit
from app.graph.trace import IngestResponse
from app.ingestion import schema_normalizer, source_router
from app.ingestion.errors import IngestionError, UnsupportedContentTypeError
from app.observability import tracing
from app.observability.http import IngestMiddleware, router as metrics_router
from app.queue.jobs import (
    EnqueueError,
    IdempotencyLostError,
    JobStoreUnavailable,
    enqueue_job,
    get_job,
    wait_for_job,
)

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
      3. Ping Redis.  An unreachable Redis only logs a warning: the app still starts
         and serves reads, but /ingest answers 503 until Redis is back.

    Shutdown:
      1. Close the Redis client.
      2. Drain and close the connection pools.
    """
    tracing.setup("driftengine-api")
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
            "(/ingest answers 503 until it is back)."
        )

    logger.info("Application ready.")
    yield

    logger.info("Application shutdown: closing Redis client and connection pools.")
    await close_redis()
    await close_pool()
    await asyncio.to_thread(tracing.shutdown)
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

from app.routers.dashboard import router as dashboard_router  # noqa: E402
from app.routers.jobs_api import JobStatus, router as jobs_router  # noqa: E402
from app.routers.read_api import (  # noqa: E402
    DATA_SOURCE_HEADER,
    REPLICA_LAG_HEADER,
    router as read_router,
)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["http://localhost:9999"],
    allow_credentials=True,
    allow_methods=["GET", "POST", "PATCH"],
    allow_headers=["*"],
    # Gateway response headers the dashboard's JS must be able to read cross-origin.
    expose_headers=[
        "Retry-After", "Idempotent-Replayed", DATA_SOURCE_HEADER, REPLICA_LAG_HEADER,
    ],
)

# A web page can point its own host name at 127.0.0.1 (DNS rebinding) and then read this API
# as its own origin.  The Host header still carries that name.
app.add_middleware(
    TrustedHostMiddleware, allowed_hosts=settings.allowed_hosts, www_redirect=False)
# Added last, so it is outermost and sees every response of the ingest routes.
app.add_middleware(IngestMiddleware)

app.include_router(metrics_router)
app.include_router(dashboard_router, prefix="/dashboard", tags=["dashboard"])
app.include_router(jobs_router, tags=["jobs"])
app.include_router(read_router, tags=["read"])


# ── Request / Response models ─────────────────────────────────────────────────

class IngestRequest(BaseModel):
    """Incoming JSON payload for the /ingest endpoint (``flat_json`` source shape).

    The route reads the raw body (so source adapters can parse other shapes);
    this model documents the default shape in OpenAPI.

    Fields:
        table:     Target PostgreSQL table name: ``[A-Za-z_][A-Za-z0-9_]{0,62}``,
                   lower-cased; system tables and reserved words are rejected.
        payload:   Non-empty JSON object to ingest.  Top-level keys follow the same
                   rule as ``table`` and are lower-cased; ``id``, ``ingested_at`` and
                   reserved words are rejected.  Nested keys are not touched.
        source_id: Optional source identifier (1-64 chars of ``[A-Za-z0-9_.-]``);
                   the ``X-Source-ID`` header takes precedence.  Default ``"default"``.
    """

    table: str
    payload: dict[str, Any]
    source_id: str | None = None


class ErrorResponse(BaseModel):
    """Body of every gateway rejection (same shape as FastAPI's own errors)."""

    detail: str


class JobErrorResponse(ErrorResponse):
    """An error about a job that exists, or may exist."""

    job_id: str


class IngestAccepted(BaseModel):
    """Body of ``202 Accepted``."""

    job_id: str
    # PENDING for a new job; a replay reports the job's current status.
    status: JobStatus


# ── Routes ────────────────────────────────────────────────────────────────────

_RETRY_AFTER_HEADER = {
    "Retry-After": {
        "description": "Seconds to wait before retrying.",
        "schema": {"type": "integer"},
    }
}

_REPLAY_HEADER_DOC = {
    REPLAY_HEADER: {
        "description": "`true` when an earlier request with the same key created the job.",
        "schema": {"type": "string", "enum": ["true"]},
    }
}

# /ingest/sync only: the result body has no job id (POST /ingest has it in its body).
JOB_ID_HEADER = "X-Job-ID"

_JOB_ID_HEADER_DOC = {
    JOB_ID_HEADER: {
        "description": "Id of the job this response is about: `GET /jobs/{job_id}`.",
        "schema": {"type": "string"},
    }
}

# Responses of both ingest routes.
_GATEWAY_RESPONSES: dict[int | str, dict[str, Any]] = {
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
        "description": "A request with the same `X-Idempotency-Key` is being enqueued right now.",
        "headers": _RETRY_AFTER_HEADER,
    },
    415: {
        "model": ErrorResponse,
        "description": "The `Content-Type` is missing or not `application/json`.",
    },
    422: {
        "model": ErrorResponse,
        "description": (
            "Missing or invalid `table`, `payload` (must be a non-empty object) or top-level "
            "payload key; a key that appears twice in one JSON object, at any depth; two "
            "keys that differ only in case; a key named `id` or "
            "`ingested_at`; a table name or key that is a PostgreSQL reserved word; `table` "
            "is a system table; a number that cannot be kept exactly (`0.1234567890123456789`, "
            "`1e400`, `NaN`); text with a NUL character or half a surrogate pair; or the `X-Idempotency-Key` was already used with a different "
            "request.  For a `nested_json` or `key_value` source also: a body of the wrong "
            "shape, an unknown key, and a `key_value` field that cannot be converted to its "
            "`type` exactly."
        ),
    },
    429: {
        "model": ErrorResponse,
        "description": "Rate limit exceeded for this source (100/minute and 20 per 10 s by default).",
        "headers": _RETRY_AFTER_HEADER,
    },
    503: {
        "model": ErrorResponse,
        "description": (
            "The ingestion queue is at capacity (`Retry-After: 30`), or the job could not be "
            "enqueued because Redis is unavailable (`Retry-After: 5`, and the body also has "
            "the `job_id`)."
        ),
        "headers": _RETRY_AFTER_HEADER,
    },
}

_GATEWAY_DESCRIPTION = (
    "**Body** (default `flat_json` shape): `{\"table\": \"orders\", \"payload\": {...}}`, "
    "optionally with `source_id`.  Send it as `Content-Type: application/json`.\n\n"
    "**Other shapes**, for a source listed in `SOURCE_ADAPTERS`: `nested_json` "
    "`{\"meta\": {\"table\": \"orders\"}, \"data\": {...}}` (other keys in `meta` are "
    "ignored); `key_value` `{\"table\": \"orders\", \"fields\": [{\"key\": \"amount\", "
    "\"value\": \"9.5\", \"type\": \"float\"}]}` (`type` is optional: `string`, `integer`, "
    "`float`, `boolean`).  Both take `source_id` too and reject any other top-level key.\n\n"
    "**Names:** `table` and the top-level payload keys must match "
    "`[A-Za-z_][A-Za-z0-9_]{0,62}` and are lower-cased (`userName` → column `username`).  "
    "PostgreSQL reserved words (`order`, `user`, `left`, ...) are rejected, and so are the "
    "keys `id` and `ingested_at`, which DriftEngine fills itself.  "
    "Keys inside nested objects are stored as sent.  "
    "A key that appears twice in one object, at any depth, is rejected.\n\n"
    "**Values:** a JSON number is accepted only if it can be kept exactly, about 15 "
    "significant digits for a decimal; whole numbers may be longer.  Send a longer decimal "
    "as a string (`\"12345678901234567.89\"`): it is stored exactly, in a numeric column too.\n\n"
    "**Types:** a value that its existing column can hold exactly is stored (`50` or `\"19.99\"` "
    "in a numeric column).  Any other value of another type is a type conflict: nothing is "
    "executed, a proposed `ALTER COLUMN ... TYPE` is recorded for review (`PENDING_REVIEW` in "
    "`schema_migration_log`), and the payload goes to the dead-letter queue "
    "(`terminal_status: DLQ`, failure reason `TYPE_CONFLICT`).  Once a proposal is rejected "
    "(`PATCH /dashboard/migration/{id}/review`), that column gets no new one.  A proposal that "
    "fails validation is not recorded; the payload is dead-lettered all the same.\n\n"
    "**Headers**\n"
    "- `X-Source-ID` — identifies the sending source (rate limiting, adapter choice). "
    "Falls back to `source_id` in the body, then `default`.\n"
    "- `X-Idempotency-Key` — optional.  Retrying with the same key never creates a second "
    "job: the response is about the first one, with `Idempotent-Replayed: true`.  `/ingest` "
    "and `/ingest/sync` share keys.  Reusing a key with a different body gets 422.  A job "
    "that CRASHED can be retried with its key.\n\n"
    "**Pipeline order:** normalize → rate limit → request idempotency → backpressure → enqueue."
)

_INGEST_REQUEST_BODY = {
    "requestBody": {
        "required": True,
        "content": {"application/json": {"schema": IngestRequest.model_json_schema()}},
    }
}

SourceIdHeader = Annotated[
    str | None,
    Header(
        alias="X-Source-ID",
        description=(
            "Source identifier: 1-64 characters from `[A-Za-z0-9_.-]`.  "
            "Overrides `source_id` in the body; default `default`."
        ),
    ),
]
IdempotencyKeyHeader = Annotated[
    str | None,
    Header(
        alias="X-Idempotency-Key",
        description=(
            "Optional client-chosen key (1-255 printable ASCII characters), "
            "scoped per source, for safely retrying this request."
        ),
    ),
]


def _require_json(request: Request) -> None:
    """Raise ``UnsupportedContentTypeError`` unless the body is declared as JSON.

    A web page on any origin can send a POST with no Content-Type or with one of the form
    types and skip the CORS preflight.  ``application/json`` always needs the preflight,
    which only the dashboard's origin passes.
    """
    declared = request.headers.get("content-type", "").split(";", 1)[0].strip().lower()
    if declared != "application/json":
        raise UnsupportedContentTypeError("Content-Type must be application/json.")


async def _gateway_and_enqueue(
    request: Request, x_source_id: str | None, x_idempotency_key: str | None
) -> tuple[str, bool] | JSONResponse:
    """Run the gateway pipeline and enqueue the job.

    Returns ``(job_id, replayed)``, or the error response if enqueueing failed.
    Gateway rejections raise HTTPException.
    """
    # ── 1. Source + normalize ─────────────────────────────────────────────────
    try:
        _require_json(request)
        raw_body = await request.body()
        source_id = source_router.resolve_source_id(raw_body, x_source_id)
        request.state.source_id = source_id          # for IngestMiddleware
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
    if dedup.replay_job_id is not None:
        logger.info("Ingest replay — source_id=%s table=%s job_id=%s",
                    source_id, table, dedup.replay_job_id)
        return dedup.replay_job_id, True

    job_id = str(uuid4())
    try:
        # ── 4. Backpressure (503) ─────────────────────────────────────────────
        await check_backpressure()
        # ── 5. Enqueue; the idempotency marker becomes the job record here ────
        await enqueue_job(job_id, source_id, table, payload, dedup.claim)
    except IdempotencyLostError as exc:
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail="A request with this idempotency key is still being processed.",
            headers={"Retry-After": "1"},
        ) from exc
    except EnqueueError:
        await dedup.release()
        return JSONResponse(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            content={
                "detail": "The job queue is unavailable; the job was not confirmed as enqueued.",
                "job_id": job_id,
            },
            headers={"Retry-After": "5"},
        )
    except BaseException:
        # Backpressure 503 or a cancelled request: clear the in-flight marker so the
        # client can retry with the same key.  (A no-op once the job is enqueued.)
        await dedup.release()
        raise

    logger.info("Enqueued — source_id=%s table=%s job_id=%s keys=%s",
                source_id, table, job_id, list(payload.keys()))
    return job_id, False


@app.post(
    "/ingest",
    response_model=IngestAccepted,
    status_code=status.HTTP_202_ACCEPTED,
    summary="Enqueue a JSON payload",
    description=(
        "Enqueues the payload and returns at once with a `job_id`.  Follow the job with "
        "`GET /jobs/{job_id}`.\n\n" + _GATEWAY_DESCRIPTION
    ),
    responses={202: {"headers": _REPLAY_HEADER_DOC}, **_GATEWAY_RESPONSES},
    openapi_extra=_INGEST_REQUEST_BODY,
)
async def ingest(
    request: Request,
    x_source_id: SourceIdHeader = None,
    x_idempotency_key: IdempotencyKeyHeader = None,
) -> JSONResponse:
    """POST /ingest — enqueue and return 202 + job_id."""
    enqueued = await _gateway_and_enqueue(request, x_source_id, x_idempotency_key)
    if isinstance(enqueued, JSONResponse):
        return enqueued
    job_id, replayed = enqueued

    job_status = "PENDING"
    if replayed:
        try:
            job = await get_job(job_id)
            job_status = job["status"] if job else job_status
        except JobStoreUnavailable:
            pass
    return JSONResponse(
        status_code=status.HTTP_202_ACCEPTED,
        content={"job_id": job_id, "status": job_status},
        headers={REPLAY_HEADER: "true"} if replayed else None,
    )


@app.post(
    "/ingest/sync",
    response_model=IngestResponse,
    status_code=status.HTTP_200_OK,
    summary="Ingest a JSON payload and wait for the result",
    description=(
        "Same pipeline and same queue as `POST /ingest`, but waits for the job and returns its "
        "result.  For development and demos.\n\n" + _GATEWAY_DESCRIPTION
    ),
    responses={
        200: {
            "description": "Processed (see `terminal_status`).",
            "headers": {**_REPLAY_HEADER_DOC, **_JOB_ID_HEADER_DOC},
        },
        **_GATEWAY_RESPONSES,
        500: {"model": JobErrorResponse, "description": "The job CRASHED without an outcome."},
        504: {
            "model": JobErrorResponse,
            "description": "Not finished in time.  The job keeps running: poll `GET /jobs/{job_id}`.",
        },
    },
    openapi_extra=_INGEST_REQUEST_BODY,
)
async def ingest_sync(
    request: Request,
    x_source_id: SourceIdHeader = None,
    x_idempotency_key: IdempotencyKeyHeader = None,
) -> JSONResponse:
    """POST /ingest/sync — enqueue, wait (bounded), return the result."""
    enqueued = await _gateway_and_enqueue(request, x_source_id, x_idempotency_key)
    if isinstance(enqueued, JSONResponse):
        return enqueued
    job_id, replayed = enqueued
    headers = {JOB_ID_HEADER: job_id}
    if replayed:
        headers[REPLAY_HEADER] = "true"

    timeout_s = settings.ingest_sync_timeout_s
    job = await wait_for_job(job_id, timeout_s)
    if job is None:
        return JSONResponse(
            status_code=status.HTTP_504_GATEWAY_TIMEOUT,
            content={
                "detail": (
                    f"Job {job_id} did not finish within {timeout_s:g}s. "
                    f"It is still queued or running: poll GET /jobs/{job_id}."
                ),
                "job_id": job_id,
            },
            headers=headers,
        )
    # A job that gave up on an unreachable database has a normal result
    # (terminal_status DB_UNAVAILABLE).  Any other CRASHED job has no outcome.
    if job["result"] is None or (
        job["status"] == "CRASHED" and job["terminal_status"] != "DB_UNAVAILABLE"
    ):
        return JSONResponse(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            content={"detail": job["terminal_reason"] or f"Job {job_id} crashed.", "job_id": job_id},
            headers=headers,
        )
    return JSONResponse(content=job["result"], headers=headers)


@app.get("/health", summary="Health check")
async def health() -> JSONResponse:
    """GET /health — liveness probe for Docker healthcheck and load balancers."""
    return JSONResponse(content={"status": "ok"})

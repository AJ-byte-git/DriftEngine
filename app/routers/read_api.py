"""
app/routers/read_api.py
───────────────────────
The CQRS read API (docs/extended-features/plan.md § Layer 9).

    GET /schema/{table}/history    DDL applied to a table (paginated)
    GET /schema/{table}/columns    its columns now
    GET /dlq                       dead-lettered payloads (paginated)
    GET /dlq/{dlq_id}              one of them, with payload, error and SQL
    GET /jobs                      jobs, newest first (paginated, filtered)
    GET /metrics/drift-summary     counts over migrations, DLQ and stale columns

Every query runs on the read-only pool, and every response, errors included, has

    X-Data-Source:    replica
    X-Replica-Lag-Ms: 0 if the read pool is the primary; on a standby, how far behind
                      it is; -1 if it could not be measured

A read database that does not answer gives 503.  DriftEngine's own tables and
``pg_*`` names are never a ``{table}`` (404).
"""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Callable
from contextlib import asynccontextmanager
from datetime import datetime, timezone
from typing import Annotated, Any, AsyncGenerator

import psycopg
from fastapi import APIRouter, Depends, HTTPException, Query, Request, Response, status
from fastapi import Path as PathParam
from fastapi.exception_handlers import (
    http_exception_handler,
    request_validation_exception_handler,
)
from fastapi.exceptions import RequestValidationError
from fastapi.routing import APIRoute
from psycopg import AsyncConnection
from psycopg.rows import dict_row
from pydantic import BaseModel

from app.db import ingestion_jobs
from app.db.connection import get_replica_connection
from app.db.identifiers import IDENTIFIER_RULE, is_reserved_table, is_safe_identifier
from app.db.metadata_tables import SYSTEM_TABLES
from app.queue.jobs import job_from_row
from app.routers.jobs_api import JobResponse, JobStatus

logger = logging.getLogger(__name__)

DATA_SOURCE_HEADER = "X-Data-Source"
REPLICA_LAG_HEADER = "X-Replica-Lag-Ms"

_LAG_TIMEOUT_S = 2.0
_REQUEST_TIMEOUT_S = 10.0

_MAX_LIMIT = 200
_MAX_OFFSET = 2**31 - 1
_MAX_ID = 2**63 - 1

# 0 on a primary.  On a standby that has replayed everything it received *and* is still
# connected, also 0 (an idle primary would otherwise look like growing lag); else the
# age of the last replayed commit.  NULL if nothing has been replayed yet.
_LAG_SQL = """
    SELECT CASE
        WHEN NOT pg_is_in_recovery() THEN 0
        WHEN pg_last_wal_receive_lsn() = pg_last_wal_replay_lsn()
             AND EXISTS (SELECT 1 FROM pg_stat_wal_receiver WHERE status = 'streaming')
            THEN 0
        ELSE ceil(EXTRACT(EPOCH FROM clock_timestamp() - pg_last_xact_replay_timestamp())
                  * 1000)
    END
"""


# ═══════════════════════════════════════════════════════════════════════════════
# Headers and errors
# ═══════════════════════════════════════════════════════════════════════════════

async def replica_lag_ms() -> int:
    """How far the read pool is behind the primary; -1 if that cannot be measured."""
    try:
        async with asyncio.timeout(_LAG_TIMEOUT_S):
            async with get_replica_connection() as conn:
                cur = await conn.execute(_LAG_SQL)
                lag = (await cur.fetchone())[0]
        return -1 if lag is None else max(0, int(lag))
    except Exception as exc:  # noqa: BLE001 — a header must not fail the request
        logger.warning("replica_lag_ms: not measured (%s)", type(exc).__name__)
        return -1


class _ReplicaRoute(APIRoute):
    """Adds the two headers to every response of a route, errors included."""

    def get_route_handler(self) -> Callable:
        handle = super().get_route_handler()

        async def with_replica_headers(request: Request) -> Response:
            # Measured before the read, so the data is at least this fresh.
            lag_ms = await replica_lag_ms()
            try:
                async with asyncio.timeout(_REQUEST_TIMEOUT_S):
                    response = await handle(request)
            except RequestValidationError as exc:
                response = await request_validation_exception_handler(request, exc)
            except HTTPException as exc:
                response = await http_exception_handler(request, exc)
            except (psycopg.Error, TimeoutError) as exc:
                logger.error("read API: %s failed (%s: %s)",
                             request.url.path, type(exc).__name__, exc)
                response = await http_exception_handler(request, HTTPException(
                    status.HTTP_503_SERVICE_UNAVAILABLE,
                    detail="The read database is unavailable.",
                    headers={"Retry-After": "5"},
                ))
            response.headers[DATA_SOURCE_HEADER] = "replica"
            response.headers[REPLICA_LAG_HEADER] = str(lag_ms)
            return response

        return with_replica_headers


class _Error(BaseModel):
    detail: str


_UNAVAILABLE = {503: {"model": _Error, "description": "The read database does not answer."}}
_NOT_FOUND = {404: {"model": _Error}, **_UNAVAILABLE}

router = APIRouter(route_class=_ReplicaRoute)


# ═══════════════════════════════════════════════════════════════════════════════
# Parameters and helpers
# ═══════════════════════════════════════════════════════════════════════════════

def _checked_table(name: str) -> str:
    """*name* lower-cased, as the gateway does; 422 if unsafe, 404 if reserved."""
    if not is_safe_identifier(name):
        raise HTTPException(
            status.HTTP_422_UNPROCESSABLE_ENTITY,
            detail=f"Not a table name: it must match {IDENTIFIER_RULE}.",
        )
    if is_reserved_table(name):
        raise HTTPException(status.HTTP_404_NOT_FOUND, detail=f"Table not found: {name}")
    return name.lower()


def _table_param(table: Annotated[str, PathParam(description=IDENTIFIER_RULE)]) -> str:
    return _checked_table(table)


Table = Annotated[str, Depends(_table_param)]
Limit = Annotated[int, Query(ge=1, le=_MAX_LIMIT)]
Offset = Annotated[int, Query(ge=0, le=_MAX_OFFSET)]


@asynccontextmanager
async def _snapshot() -> AsyncGenerator[AsyncConnection, None]:
    """A read-only connection whose queries all see the same moment."""
    async with get_replica_connection() as conn:
        await conn.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ")
        yield conn


async def _rows(conn: AsyncConnection, query: str, params: tuple = ()) -> list[dict]:
    async with conn.cursor(row_factory=dict_row) as cur:
        await cur.execute(query, params)
        return await cur.fetchall()


def _utc(rows: list[dict], *fields: str) -> list[dict]:
    """*rows* with the timestamps in *fields* as ISO-8601 UTC strings."""
    for row in rows:
        for field in fields:
            if isinstance(row[field], datetime):
                row[field] = row[field].astimezone(timezone.utc).isoformat()
    return rows


async def _table_exists(conn: AsyncConnection, table: str) -> bool:
    cur = await conn.execute(
        """
        SELECT 1 FROM information_schema.tables
        WHERE table_schema = 'public' AND table_type = 'BASE TABLE' AND table_name = %s
        """,
        (table,),
    )
    return await cur.fetchone() is not None


# ═══════════════════════════════════════════════════════════════════════════════
# Schema
# ═══════════════════════════════════════════════════════════════════════════════

class Migration(BaseModel):
    id: int
    applied_at: str                     # PENDING_REVIEW: when it was proposed (it has not run)
    ddl_statement: str
    drift_type: str
    llm_generated: bool
    semantic_note: str | None
    status: str                         # APPLIED | PENDING_REVIEW | ROLLED_BACK
    reviewed_by: str | None


class MigrationHistory(BaseModel):
    table: str
    history: list[Migration]            # newest first
    total: int
    limit: int
    offset: int


class Column(BaseModel):
    name: str
    type: str                           # information_schema.columns.data_type
    nullable: bool
    default: str | None


class TableColumns(BaseModel):
    table: str
    columns: list[Column]               # in table order


@router.get(
    "/schema/{table}/history",
    response_model=MigrationHistory,
    summary="Migration history of a table",
    responses=_NOT_FOUND,
)
async def schema_history(table: Table, limit: Limit = 50, offset: Offset = 0) -> dict:
    async with _snapshot() as conn:
        cur = await conn.execute(
            "SELECT count(*) FROM schema_migration_log WHERE table_name = %s", (table,)
        )
        total = (await cur.fetchone())[0]
        # The history of a dropped table stays readable.
        if total == 0 and not await _table_exists(conn, table):
            raise HTTPException(status.HTTP_404_NOT_FOUND, detail=f"Table not found: {table}")
        history = await _rows(
            conn,
            """
            SELECT id, applied_at, ddl_statement, drift_type, llm_generated,
                   semantic_note, status, reviewed_by
            FROM schema_migration_log
            WHERE table_name = %s
            ORDER BY applied_at DESC, id DESC
            LIMIT %s OFFSET %s
            """,
            (table, limit, offset),
        )
    return {
        "table": table, "history": _utc(history, "applied_at"),
        "total": total, "limit": limit, "offset": offset,
    }


@router.get(
    "/schema/{table}/columns",
    response_model=TableColumns,
    summary="Columns of a table",
    responses=_NOT_FOUND,
)
async def schema_columns(table: Table) -> dict:
    async with _snapshot() as conn:
        if not await _table_exists(conn, table):
            raise HTTPException(status.HTTP_404_NOT_FOUND, detail=f"Table not found: {table}")
        columns = await _rows(
            conn,
            """
            SELECT column_name AS name, data_type AS type,
                   is_nullable = 'YES' AS nullable, column_default AS "default"
            FROM information_schema.columns
            WHERE table_schema = 'public' AND table_name = %s
            ORDER BY ordinal_position
            """,
            (table,),
        )
    return {"table": table, "columns": columns}


# ═══════════════════════════════════════════════════════════════════════════════
# Dead-letter queue
# ═══════════════════════════════════════════════════════════════════════════════

class DlqSummary(BaseModel):
    id: int
    failed_at: str
    target_table: str
    failure_reason: str
    pg_error_message: str | None
    retry_count: int
    resolved: bool


class DlqEntry(DlqSummary):
    raw_payload: Any
    pg_traceback: str | None
    last_attempted_sql: str | None
    rag_context_used: list[Any] | None


class DlqList(BaseModel):
    entries: list[DlqSummary]           # newest first
    total: int
    limit: int
    offset: int


_DLQ_SUMMARY = (
    "id, failed_at, target_table, failure_reason, pg_error_message, retry_count, resolved"
)


@router.get("/dlq", response_model=DlqList, summary="Dead-letter queue", responses=_UNAVAILABLE)
async def dlq_list(limit: Limit = 50, offset: Offset = 0) -> dict:
    async with _snapshot() as conn:
        cur = await conn.execute("SELECT count(*) FROM dlq_ingestion_failures")
        total = (await cur.fetchone())[0]
        entries = await _rows(
            conn,
            f"SELECT {_DLQ_SUMMARY} FROM dlq_ingestion_failures "
            "ORDER BY failed_at DESC, id DESC LIMIT %s OFFSET %s",
            (limit, offset),
        )
    return {
        "entries": _utc(entries, "failed_at"),
        "total": total, "limit": limit, "offset": offset,
    }


@router.get(
    "/dlq/{dlq_id}",
    response_model=DlqEntry,
    summary="Dead-letter entry",
    responses=_NOT_FOUND,
)
async def dlq_entry(dlq_id: Annotated[int, PathParam(ge=1, le=_MAX_ID)]) -> dict:
    async with _snapshot() as conn:
        rows = await _rows(
            conn,
            f"SELECT {_DLQ_SUMMARY}, raw_payload, pg_traceback, last_attempted_sql, "
            "rag_context_used FROM dlq_ingestion_failures WHERE id = %s",
            (dlq_id,),
        )
    if not rows:
        raise HTTPException(status.HTTP_404_NOT_FOUND, detail=f"DLQ entry not found: {dlq_id}")
    return _utc(rows, "failed_at")[0]


# ═══════════════════════════════════════════════════════════════════════════════
# Jobs
# ═══════════════════════════════════════════════════════════════════════════════

class JobList(BaseModel):
    jobs: list[JobResponse]             # newest first
    total: int                          # every job matching the filters
    limit: int
    offset: int


@router.get(
    "/jobs",
    response_model=JobList,
    summary="List jobs",
    description=(
        "Read from `ingestion_jobs`, so `nodes` is empty and `attempt` and `current_node` "
        "are null.  `result` is null too, because it can be large.  `GET /jobs/{job_id}` "
        "has them all."
    ),
    responses={404: {"model": _Error, "description": "`target_table` is reserved."},
               **_UNAVAILABLE},
)
async def job_list(
    status_filter: Annotated[JobStatus | None, Query(alias="status")] = None,
    target_table: Annotated[str | None, Query(description=IDENTIFIER_RULE)] = None,
    limit: Limit = 50,
    offset: Offset = 0,
) -> dict:
    if target_table is not None:
        target_table = _checked_table(target_table)
    async with _snapshot() as conn:
        rows, total = await ingestion_jobs.list_page(
            conn, status=status_filter, target_table=target_table, limit=limit, offset=offset
        )
    return {
        "jobs": [job_from_row(row) for row in rows],
        "total": total, "limit": limit, "offset": offset,
    }


# ═══════════════════════════════════════════════════════════════════════════════
# Drift summary
# ═══════════════════════════════════════════════════════════════════════════════

class MigrationCounts(BaseModel):
    total: int
    llm_generated: int
    by_drift_type: dict[str, int]
    by_status: dict[str, int]


class DlqCounts(BaseModel):
    total: int
    unresolved: int
    by_failure_reason: dict[str, int]


class TableDrift(BaseModel):
    table: str
    migrations: int
    last_migration_at: str


class DriftSummary(BaseModel):
    migrations: MigrationCounts
    dlq: DlqCounts
    stale_column_candidates: int
    tables: list[TableDrift]            # the 50 most recently migrated; proposals never run are not counted


@router.get(
    "/metrics/drift-summary",
    response_model=DriftSummary,
    summary="Drift summary",
    responses=_UNAVAILABLE,
)
async def drift_summary() -> dict:
    async with _snapshot() as conn:
        migrations = await _rows(
            conn,
            """
            SELECT drift_type, status, count(*) AS n,
                   count(*) FILTER (WHERE llm_generated) AS llm
            FROM schema_migration_log GROUP BY drift_type, status
            """,
        )
        dlq = await _rows(
            conn,
            """
            SELECT failure_reason, count(*) AS n,
                   count(*) FILTER (WHERE NOT resolved) AS unresolved
            FROM dlq_ingestion_failures GROUP BY failure_reason
            """,
        )
        cur = await conn.execute(
            "SELECT count(*) FROM column_presence_log WHERE status = 'STALE_COLUMN_CANDIDATE'"
        )
        stale = (await cur.fetchone())[0]
        # A proposal that waits for review or was rejected never ran (ddl_runner).
        tables = await _rows(
            conn,
            """
            SELECT table_name AS table, count(*) AS migrations,
                   max(applied_at) AS last_migration_at
            FROM schema_migration_log
            WHERE table_name <> ALL(%s) AND NOT starts_with(table_name, 'pg_')
              AND status <> 'PENDING_REVIEW'
              AND NOT (status = 'ROLLED_BACK' AND column_name IS NOT NULL
                       AND drift_type = 'LLM_GENERATED')
            GROUP BY table_name
            ORDER BY max(applied_at) DESC, table_name
            LIMIT 50
            """,
            (list(SYSTEM_TABLES),),
        )

    def totals(rows: list[dict], key: str) -> dict[str, int]:
        counts: dict[str, int] = {}
        for row in rows:
            counts[row[key]] = counts.get(row[key], 0) + row["n"]
        return counts

    return {
        "migrations": {
            "total": sum(r["n"] for r in migrations),
            "llm_generated": sum(r["llm"] for r in migrations),
            "by_drift_type": totals(migrations, "drift_type"),
            "by_status": totals(migrations, "status"),
        },
        "dlq": {
            "total": sum(r["n"] for r in dlq),
            "unresolved": sum(r["unresolved"] for r in dlq),
            "by_failure_reason": totals(dlq, "failure_reason"),
        },
        "stale_column_candidates": stale,
        "tables": _utc(tables, "last_migration_at"),
    }

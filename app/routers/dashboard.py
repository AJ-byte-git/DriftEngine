"""
app/routers/dashboard.py
────────────────────────
All dashboard API endpoints — prefixed /dashboard in app/main.py.

Endpoints:
  GET  /dashboard/health
  GET  /dashboard/stats
  GET  /dashboard/databases
  GET  /dashboard/databases/{db}/tables
  GET  /dashboard/databases/{db}/tables/{table}/schema
  GET  /dashboard/databases/{db}/tables/{table}/sample
  GET  /dashboard/databases/{db}/tables/{table}/history
  POST /dashboard/analysis
  GET  /dashboard/analysis/history
  GET  /dashboard/analysis/{id}

Rules:
- Uses the existing psycopg3 pool from app/db/connection.py.
- Never interpolates table or database names directly into SQL — always
  validates against an allowlist first.
- Creates no new tables in etl_db — dashboard data goes to dashboard_db only.
- Uses google-generativeai (already installed) for the analysis endpoint.
- Never raises 500 on health check — always returns 200 with status fields.
"""

from __future__ import annotations

import json
import logging
from datetime import datetime, timezone
from typing import Any

import psycopg
import psycopg_pool
from psycopg import sql
from fastapi import APIRouter, Depends, HTTPException, Request, status
from fastapi.responses import JSONResponse
from pydantic import BaseModel

from app.cache.schema_cache import invalidate_schema
from app.config import settings
from app.db.connection import get_pool
from app.db.metadata_tables import SYSTEM_TABLES
from app.execution.ddl_runner import (
    MigrationNotFoundError,
    ReviewRefusedError,
    is_approvable,
    review_proposal,
)
from app.observability import metrics

logger = logging.getLogger(__name__)

router = APIRouter()

# ── DSN helpers ───────────────────────────────────────────────────────────────

def _make_conninfo(db_name: str) -> str:
    """Swap the database name in the configured DSN."""
    base = settings.postgres_dsn.replace("postgresql+psycopg://", "postgresql://")
    # Replace the database component (last path segment)
    if "/" in base:
        prefix = base.rsplit("/", 1)[0]
        # Strip any query string from db name
        db_clean = db_name.split("?")[0]
        return f"{prefix}/{db_clean}"
    return base


async def _get_conn_for_db(db_name: str) -> psycopg.AsyncConnection:
    """Open a single async connection to the named database.

    Used for cross-database queries (e.g. dashboard_db) where the pool
    always points at etl_db.  Caller must close the returned connection.
    """
    conninfo = _make_conninfo(db_name)
    return await psycopg.AsyncConnection.connect(conninfo)


def _json_safe(value: Any) -> Any:
    """Recursively convert psycopg types to JSON-serialisable Python types."""
    if isinstance(value, datetime):
        return value.isoformat()
    if hasattr(value, "__float__"):  # Decimal
        return str(value)
    return value


def _row_to_dict(row: tuple, columns: list[str]) -> dict:
    return {col: _json_safe(val) for col, val in zip(columns, row)}


# ── Pydantic models ───────────────────────────────────────────────────────────

class AnalysisRequest(BaseModel):
    databases_in_context: list[str]
    tables_in_context: list[str]


# ═══════════════════════════════════════════════════════════════════════════════
# GET /dashboard/health
# ═══════════════════════════════════════════════════════════════════════════════

@router.get("/health", summary="Dashboard health check")
async def dashboard_health() -> JSONResponse:
    """Check FastAPI is alive and etl_db is reachable."""
    checked_at = datetime.now(timezone.utc).isoformat()
    db_status = "ok"
    error_msg: str | None = None

    try:
        pool = get_pool()
        async with pool.connection() as conn:
            await conn.execute("SELECT 1")
    except Exception as exc:
        db_status = "error"
        error_msg = str(exc)
        logger.warning("Health check — database unreachable: %s", exc)

    body: dict[str, Any] = {
        "api": "ok",
        "database": db_status,
        "checked_at": checked_at,
    }
    if error_msg:
        body["error"] = error_msg

    return JSONResponse(content=body)


# ═══════════════════════════════════════════════════════════════════════════════
# GET /dashboard/stats
# ═══════════════════════════════════════════════════════════════════════════════

@router.get("/stats", summary="Overview statistics")
async def dashboard_stats() -> JSONResponse:
    """Quick stats for the Overview page — all values from etl_db."""
    try:
        pool = get_pool()
        async with pool.connection() as conn:
            # Count user tables in public schema
            cur = await conn.execute(
                """
                SELECT COUNT(*)
                FROM information_schema.tables
                WHERE table_schema = 'public'
                  AND table_type = 'BASE TABLE'
                  AND table_name <> ALL(%s)
                """,
                (list(SYSTEM_TABLES),),
            )
            total_tables = (await cur.fetchone())[0]

            cur = await conn.execute("SELECT COUNT(*) FROM schema_migration_log")
            total_migrations = (await cur.fetchone())[0]

            cur = await conn.execute(
                "SELECT COUNT(*) FROM schema_migration_log WHERE status = 'PENDING_REVIEW'"
            )
            pending_review_count = (await cur.fetchone())[0]

            cur = await conn.execute("SELECT COUNT(*) FROM dlq_ingestion_failures")
            dlq_count = (await cur.fetchone())[0]

            cur = await conn.execute("SELECT COUNT(*) FROM vector_drift_memory")
            vector_memory_count = (await cur.fetchone())[0]

            cur = await conn.execute("SELECT COUNT(*) FROM vector_semantic_graph")
            semantic_graph_entries = (await cur.fetchone())[0]

            cur = await conn.execute(
                "SELECT COUNT(*) FROM column_presence_log WHERE status = 'STALE_COLUMN_CANDIDATE'"
            )
            stale_column_candidates = (await cur.fetchone())[0]

    except Exception as exc:
        logger.error("Stats query failed: %s", exc)
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail=f"Failed to retrieve stats: {exc}",
        ) from exc

    return JSONResponse(
        content={
            "total_tables": total_tables,
            "total_migrations": total_migrations,
            "pending_review_count": pending_review_count,
            "dlq_count": dlq_count,
            "vector_memory_count": vector_memory_count,
            "semantic_graph_entries": semantic_graph_entries,
            "stale_column_candidates": stale_column_candidates,
        }
    )


# ═══════════════════════════════════════════════════════════════════════════════
# GET /dashboard/databases
# ═══════════════════════════════════════════════════════════════════════════════

@router.get("/databases", summary="List available databases")
async def list_databases() -> JSONResponse:
    """List non-template PostgreSQL databases."""
    # Databases excluded from the dashboard UI — system / infrastructure only
    _SYSTEM_DATABASES = frozenset({"postgres", "dashboard_db"})

    try:
        pool = get_pool()
        async with pool.connection() as conn:
            cur = await conn.execute(
                "SELECT datname FROM pg_database WHERE datistemplate = false ORDER BY datname"
            )
            rows = await cur.fetchall()
            databases = [row[0] for row in rows if row[0] not in _SYSTEM_DATABASES]
    except Exception as exc:
        logger.error("Failed to list databases: %s", exc)
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail=f"Failed to list databases: {exc}",
        ) from exc

    return JSONResponse(content={"databases": databases})


# ═══════════════════════════════════════════════════════════════════════════════
# GET /dashboard/databases/{db}/tables
# ═══════════════════════════════════════════════════════════════════════════════

@router.get("/databases/{db}/tables", summary="List user tables in a database")
async def list_tables(db: str) -> JSONResponse:
    """List user tables in the given database, excluding system tables."""
    try:
        conn = await _get_conn_for_db(db)
        try:
            async with conn.transaction():
                cur = await conn.execute(
                    """
                    SELECT table_name
                    FROM information_schema.tables
                    WHERE table_schema = 'public'
                      AND table_type = 'BASE TABLE'
                    ORDER BY table_name
                    """
                )
                rows = await cur.fetchall()
        finally:
            await conn.close()

        tables = [row[0] for row in rows if row[0] not in SYSTEM_TABLES]

    except Exception as exc:
        logger.error("Failed to list tables for db=%s: %s", db, exc)
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail=f"Failed to list tables: {exc}",
        ) from exc

    return JSONResponse(content={"database": db, "tables": tables})


# ═══════════════════════════════════════════════════════════════════════════════
# Shared helper — validate table name against allowlist
# ═══════════════════════════════════════════════════════════════════════════════

async def _validate_table(db: str, table: str) -> None:
    """Raise 404 if the table is not in the user table allowlist for that db."""
    conn = await _get_conn_for_db(db)
    try:
        async with conn.transaction():
            cur = await conn.execute(
                """
                SELECT table_name
                FROM information_schema.tables
                WHERE table_schema = 'public'
                  AND table_type = 'BASE TABLE'
                  AND table_name = %s
                """,
                (table,),
            )
            row = await cur.fetchone()
    finally:
        await conn.close()

    if row is None or table in SYSTEM_TABLES:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Table '{table}' not found in database '{db}'.",
        )


# ═══════════════════════════════════════════════════════════════════════════════
# GET /dashboard/databases/{db}/tables/{table}/schema
# ═══════════════════════════════════════════════════════════════════════════════

@router.get("/databases/{db}/tables/{table}/schema", summary="Column definitions")
async def table_schema(db: str, table: str) -> JSONResponse:
    """Return column definitions and row count for a table."""
    await _validate_table(db, table)

    try:
        conn = await _get_conn_for_db(db)
        try:
            async with conn.transaction():
                # Column definitions
                cur = await conn.execute(
                    """
                    SELECT column_name,
                           data_type,
                           is_nullable,
                           column_default
                    FROM information_schema.columns
                    WHERE table_schema = 'public'
                      AND table_name = %s
                    ORDER BY ordinal_position
                    """,
                    (table,),
                )
                col_rows = await cur.fetchall()

                # A table name may itself contain a double quote: always use Identifier.
                cur2 = await conn.execute(
                    sql.SQL("SELECT COUNT(*) FROM {}").format(sql.Identifier(table))
                )
                count_row = await cur2.fetchone()
        finally:
            await conn.close()

    except HTTPException:
        raise
    except Exception as exc:
        logger.error("Schema query failed db=%s table=%s: %s", db, table, exc)
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail=f"Failed to fetch schema: {exc}",
        ) from exc

    columns = [
        {
            "name": row[0],
            "type": row[1],
            "nullable": row[2] == "YES",
            "default": row[3],
        }
        for row in col_rows
    ]

    return JSONResponse(
        content={
            "database": db,
            "table": table,
            "columns": columns,
            "row_count": count_row[0],
        }
    )


# ═══════════════════════════════════════════════════════════════════════════════
# GET /dashboard/databases/{db}/tables/{table}/sample
# ═══════════════════════════════════════════════════════════════════════════════

@router.get("/databases/{db}/tables/{table}/sample", summary="Sample rows")
async def table_sample(db: str, table: str) -> JSONResponse:
    """Return up to 2 sample rows from the given table."""
    await _validate_table(db, table)

    try:
        conn = await _get_conn_for_db(db)
        try:
            async with conn.transaction():
                # Fetch column names first
                cur = await conn.execute(
                    """
                    SELECT column_name
                    FROM information_schema.columns
                    WHERE table_schema = 'public'
                      AND table_name = %s
                    ORDER BY ordinal_position
                    """,
                    (table,),
                )
                col_names = [row[0] for row in await cur.fetchall()]

                cur2 = await conn.execute(
                    sql.SQL("SELECT * FROM {} LIMIT 2").format(sql.Identifier(table))
                )
                data_rows = await cur2.fetchall()
        finally:
            await conn.close()

    except HTTPException:
        raise
    except Exception as exc:
        logger.error("Sample query failed db=%s table=%s: %s", db, table, exc)
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail=f"Failed to fetch sample: {exc}",
        ) from exc

    rows = [_row_to_dict(row, col_names) for row in data_rows]
    return JSONResponse(content={"database": db, "table": table, "rows": rows})


# ═══════════════════════════════════════════════════════════════════════════════
# GET /dashboard/databases/{db}/tables/{table}/history
# ═══════════════════════════════════════════════════════════════════════════════

@router.get("/databases/{db}/tables/{table}/history", summary="Migration history")
async def table_history(db: str, table: str) -> JSONResponse:
    """Return migration history from schema_migration_log (always in etl_db)."""
    await _validate_table(db, table)

    try:
        # History always comes from etl_db regardless of selected db
        pool = get_pool()
        async with pool.connection() as conn:
            cur = await conn.execute(
                """
                SELECT id, applied_at, ddl_statement, drift_type,
                       llm_generated, semantic_note, status, reviewed_by
                FROM schema_migration_log
                WHERE table_name = %s
                ORDER BY applied_at DESC
                """,
                (table,),
            )
            rows = await cur.fetchall()

    except HTTPException:
        raise
    except Exception as exc:
        logger.error("History query failed table=%s: %s", table, exc)
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail=f"Failed to fetch history: {exc}",
        ) from exc

    history = [
        {
            "id": row[0],
            "applied_at": _json_safe(row[1]),
            "ddl_statement": row[2],
            "drift_type": row[3],
            "llm_generated": row[4],
            "semantic_note": row[5],
            "status": row[6],
            "reviewed_by": row[7],
        }
        for row in rows
    ]

    return JSONResponse(content={"database": db, "table": table, "history": history})


# ═══════════════════════════════════════════════════════════════════════════════
# POST /dashboard/analysis
# ═══════════════════════════════════════════════════════════════════════════════

def _json_only(request: Request) -> None:
    """415 unless the body is declared as JSON.

    FastAPI also reads a body without a Content-Type as JSON.  A web page on any origin can
    send that without a CORS preflight, and each call costs Gemini quota.
    """
    declared = request.headers.get("content-type", "").split(";", 1)[0].strip().lower()
    if declared != "application/json":
        raise HTTPException(
            status_code=status.HTTP_415_UNSUPPORTED_MEDIA_TYPE,
            detail="Content-Type must be application/json.",
        )


@router.post(
    "/analysis", summary="Run Gemini analysis", dependencies=[Depends(_json_only)])
async def run_analysis(request: AnalysisRequest) -> JSONResponse:
    """
    Gather system context from etl_db, call Gemini for analysis,
    persist result to dashboard_db.analysis_sessions, return the row.
    """
    tables = request.tables_in_context
    tables_placeholder = ", ".join(["%s"] * len(tables)) if tables else "''"

    # ── Step 1: Gather context from etl_db ────────────────────────────────────
    try:
        pool = get_pool()
        async with pool.connection() as conn:
            # schema_migration_log
            if tables:
                cur = await conn.execute(
                    f"""
                    SELECT table_name, ddl_statement, drift_type, llm_generated,
                           semantic_note, status, reviewed_by, applied_at
                    FROM schema_migration_log
                    WHERE table_name IN ({tables_placeholder})
                    ORDER BY applied_at DESC
                    LIMIT 50
                    """,
                    tables,
                )
            else:
                cur = await conn.execute(
                    """
                    SELECT table_name, ddl_statement, drift_type, llm_generated,
                           semantic_note, status, reviewed_by, applied_at
                    FROM schema_migration_log
                    ORDER BY applied_at DESC
                    LIMIT 50
                    """
                )
            migration_rows = await cur.fetchall()
            migration_log = [
                {
                    "table_name": r[0], "ddl_statement": r[1], "drift_type": r[2],
                    "llm_generated": r[3], "semantic_note": r[4], "status": r[5],
                    "reviewed_by": r[6], "applied_at": _json_safe(r[7]),
                }
                for r in migration_rows
            ]

            # dlq_ingestion_failures
            if tables:
                cur = await conn.execute(
                    f"""
                    SELECT target_table, failure_reason, pg_error_message,
                           retry_count, resolved, failed_at
                    FROM dlq_ingestion_failures
                    WHERE target_table IN ({tables_placeholder})
                    ORDER BY failed_at DESC
                    LIMIT 20
                    """,
                    tables,
                )
            else:
                cur = await conn.execute(
                    """
                    SELECT target_table, failure_reason, pg_error_message,
                           retry_count, resolved, failed_at
                    FROM dlq_ingestion_failures
                    ORDER BY failed_at DESC
                    LIMIT 20
                    """
                )
            dlq_rows = await cur.fetchall()
            dlq_failures = [
                {
                    "target_table": r[0], "failure_reason": r[1],
                    "pg_error_message": r[2], "retry_count": r[3],
                    "resolved": r[4], "failed_at": _json_safe(r[5]),
                }
                for r in dlq_rows
            ]

            # vector_semantic_graph
            if tables:
                cur = await conn.execute(
                    f"""
                    SELECT source_table, source_column, related_table,
                           related_column, relationship_type, confidence
                    FROM vector_semantic_graph
                    WHERE source_table IN ({tables_placeholder})
                       OR related_table IN ({tables_placeholder})
                    """,
                    tables + tables,
                )
            else:
                cur = await conn.execute(
                    """
                    SELECT source_table, source_column, related_table,
                           related_column, relationship_type, confidence
                    FROM vector_semantic_graph
                    """
                )
            graph_rows = await cur.fetchall()
            semantic_graph = [
                {
                    "source_table": r[0], "source_column": r[1],
                    "related_table": r[2], "related_column": r[3],
                    "relationship_type": r[4], "confidence": r[5],
                }
                for r in graph_rows
            ]

            # stale columns
            if tables:
                cur = await conn.execute(
                    f"""
                    SELECT table_name, column_name, last_seen_at, status
                    FROM column_presence_log
                    WHERE status = 'STALE_COLUMN_CANDIDATE'
                      AND table_name IN ({tables_placeholder})
                    """,
                    tables,
                )
            else:
                cur = await conn.execute(
                    """
                    SELECT table_name, column_name, last_seen_at, status
                    FROM column_presence_log
                    WHERE status = 'STALE_COLUMN_CANDIDATE'
                    """
                )
            stale_rows = await cur.fetchall()
            stale_columns = [
                {
                    "table_name": r[0], "column_name": r[1],
                    "last_seen_at": _json_safe(r[2]), "status": r[3],
                }
                for r in stale_rows
            ]

    except Exception as exc:
        logger.error("Context gathering for analysis failed: %s", exc)
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail=f"Failed to gather context: {exc}",
        ) from exc

    context = {
        "schema_migration_log": migration_log,
        "dlq_ingestion_failures": dlq_failures,
        "vector_semantic_graph": semantic_graph,
        "stale_columns": stale_columns,
    }

    tables_str = ", ".join(tables) if tables else "(all tables)"

    # ── Step 2: Build prompt ──────────────────────────────────────────────────
    def _truncated_json(obj: Any, limit: int = 4000) -> str:
        s = json.dumps(obj, indent=2)
        if len(s) > limit:
            logger.warning("Truncating context field to %d chars for Gemini prompt", limit)
        return s[:limit]

    prompt = f"""You are a database analyst reviewing an autonomous schema drift and ETL migration system.
The system automatically detects JSON payload structure changes and applies DDL migrations
to a PostgreSQL database. It uses an LLM for complex cases and routes failures to a
dead-letter queue.

Below is the current state of the system for the following tables: {tables_str}

SCHEMA MIGRATION LOG:
{_truncated_json(migration_log)}

DEAD-LETTER QUEUE:
{_truncated_json(dlq_failures)}

SEMANTIC RELATIONSHIP GRAPH:
{_truncated_json(semantic_graph)}

STALE COLUMN CANDIDATES:
{_truncated_json(stale_columns)}

Provide a structured analysis covering:
1. WHAT WAS DONE — summarise all schema changes applied, grouped by table
2. HOW IT WAS CARRIED OUT — rule-based vs LLM-generated, type widenings vs additions
3. WHAT WENT WRONG — DLQ records, PENDING_REVIEW items, any patterns in failures
4. RELATIONSHIP INSIGHTS — what the semantic graph reveals about table relationships
5. SUGGESTIONS — specific actionable recommendations for schema design, pending reviews,
   stale columns, and any data quality concerns

Be concise and specific. Reference actual table and column names from the data provided.
Start your response with a one-sentence summary on a line by itself, then a blank line,
then the full analysis."""

    # ── Step 3: Call Gemini ───────────────────────────────────────────────────
    try:
        import google.generativeai as genai

        genai.configure(api_key=settings.gemini_api_key)
        model = genai.GenerativeModel("gemini-3.5-flash")
        with metrics.llm_call("gemini_llm", "analysis"):
            response = model.generate_content(prompt)
            full_text: str = response.text
    except Exception as exc:
        logger.error("Gemini analysis call failed: %s", exc)
        raise HTTPException(
            status_code=status.HTTP_502_BAD_GATEWAY,
            detail=f"Gemini API call failed: {exc}",
        ) from exc

    # ── Step 4: Extract summary (first line before blank line) ────────────────
    lines = full_text.strip().splitlines()
    summary = lines[0].strip() if lines else "Analysis complete."

    # ── Step 5: Persist to dashboard_db ──────────────────────────────────────
    triggered_at = datetime.now(timezone.utc)
    try:
        conn = await _get_conn_for_db("dashboard_db")
        try:
            async with conn.transaction():
                cur = await conn.execute(
                    """
                    INSERT INTO analysis_sessions
                        (triggered_at, databases_in_context, tables_in_context,
                         summary, full_response, input_context)
                    VALUES (%s, %s, %s, %s, %s, %s)
                    RETURNING id
                    """,
                    (
                        triggered_at,
                        json.dumps(request.databases_in_context),
                        json.dumps(request.tables_in_context),
                        summary,
                        full_text,
                        json.dumps(context),
                    ),
                )
                row = await cur.fetchone()
                new_id = row[0]
        finally:
            await conn.close()

    except Exception as exc:
        logger.error("Failed to persist analysis session: %s", exc)
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail=f"Failed to persist analysis: {exc}",
        ) from exc

    return JSONResponse(
        content={
            "id": new_id,
            "triggered_at": triggered_at.isoformat(),
            "databases_in_context": request.databases_in_context,
            "tables_in_context": request.tables_in_context,
            "summary": summary,
            "full_response": full_text,
            "input_context": context,
        }
    )


# ═══════════════════════════════════════════════════════════════════════════════
# GET /dashboard/analysis/history
# ═══════════════════════════════════════════════════════════════════════════════

@router.get("/analysis/history", summary="List past analysis sessions")
async def analysis_history() -> JSONResponse:
    """Return summary view of all past analysis sessions (no full_response/input_context)."""
    try:
        conn = await _get_conn_for_db("dashboard_db")
        try:
            async with conn.transaction():
                cur = await conn.execute(
                    """
                    SELECT id, triggered_at, databases_in_context,
                           tables_in_context, summary
                    FROM analysis_sessions
                    ORDER BY triggered_at DESC
                    """
                )
                rows = await cur.fetchall()
        finally:
            await conn.close()

    except Exception as exc:
        logger.error("Failed to fetch analysis history: %s", exc)
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail=f"Failed to fetch analysis history: {exc}",
        ) from exc

    analyses = [
        {
            "id": row[0],
            "triggered_at": _json_safe(row[1]),
            "databases_in_context": json.loads(row[2]) if isinstance(row[2], str) else row[2],
            "tables_in_context": json.loads(row[3]) if isinstance(row[3], str) else row[3],
            "summary": row[4],
        }
        for row in rows
    ]

    return JSONResponse(content={"analyses": analyses})


# ═══════════════════════════════════════════════════════════════════════════════
# GET /dashboard/analysis/{id}
# ═══════════════════════════════════════════════════════════════════════════════

@router.get("/analysis/{analysis_id}", summary="Full analysis session")
async def get_analysis(analysis_id: int) -> JSONResponse:
    """Return the full analysis session including full_response and input_context."""
    try:
        conn = await _get_conn_for_db("dashboard_db")
        try:
            async with conn.transaction():
                cur = await conn.execute(
                    """
                    SELECT id, triggered_at, databases_in_context, tables_in_context,
                           summary, full_response, input_context
                    FROM analysis_sessions
                    WHERE id = %s
                    """,
                    (analysis_id,),
                )
                row = await cur.fetchone()
        finally:
            await conn.close()

    except Exception as exc:
        logger.error("Failed to fetch analysis id=%s: %s", analysis_id, exc)
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail=f"Failed to fetch analysis: {exc}",
        ) from exc

    if row is None:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Analysis session {analysis_id} not found.",
        )

    return JSONResponse(
        content={
            "id": row[0],
            "triggered_at": _json_safe(row[1]),
            "databases_in_context": json.loads(row[2]) if isinstance(row[2], str) else row[2],
            "tables_in_context": json.loads(row[3]) if isinstance(row[3], str) else row[3],
            "summary": row[4],
            "full_response": row[5],
            "input_context": json.loads(row[6]) if isinstance(row[6], str) else row[6],
        }
    )


# ═══════════════════════════════════════════════════════════════════════════════
# GET /dashboard/review/pending
# ═══════════════════════════════════════════════════════════════════════════════

@router.get("/review/pending", summary="All items awaiting review")
async def review_pending() -> JSONResponse:
    """Return all PENDING_REVIEW migration log entries and unresolved DLQ entries.

    A migration with a `column_name` is a proposal that has not been executed: approving
    it runs its DDL.  With `approvable: false` (an `ADD COLUMN` proposed by an older
    version) it can only be rejected.  Approval of the others can be attempted, and is
    checked against the live schema then.
    """
    try:
        pool = get_pool()
        async with pool.connection() as conn:
            # Pending migrations
            cur = await conn.execute(
                """
                SELECT id, applied_at, table_name, ddl_statement,
                       drift_type, llm_generated, semantic_note,
                       status, reviewed_by, rag_context_used, column_name
                FROM schema_migration_log
                WHERE status = 'PENDING_REVIEW'
                ORDER BY applied_at DESC
                """
            )
            migration_rows = await cur.fetchall()

            # Unresolved DLQ entries
            cur = await conn.execute(
                """
                SELECT id, failed_at, target_table, raw_payload,
                       failure_reason, pg_error_message, pg_traceback,
                       retry_count, last_attempted_sql, rag_context_used, resolved
                FROM dlq_ingestion_failures
                WHERE resolved = FALSE
                ORDER BY failed_at DESC
                """
            )
            dlq_rows = await cur.fetchall()

    except Exception as exc:
        logger.error("review/pending query failed: %s", exc)
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail=f"Failed to fetch review queue: {exc}",
        ) from exc

    pending_migrations = [
        {
            "id": r[0],
            "applied_at": _json_safe(r[1]),
            "table_name": r[2],
            "ddl_statement": r[3],
            "drift_type": r[4],
            "llm_generated": r[5],
            "semantic_note": r[6],
            "status": r[7],
            "reviewed_by": r[8],
            "rag_context_used": r[9],
            "column_name": r[10],
            "approvable": is_approvable(r[3], r[2], r[10]),
        }
        for r in migration_rows
    ]

    unresolved_dlq = [
        {
            "id": r[0],
            "failed_at": _json_safe(r[1]),
            "target_table": r[2],
            "raw_payload": r[3],
            "failure_reason": r[4],
            "pg_error_message": r[5],
            "pg_traceback": r[6],
            "retry_count": r[7],
            "last_attempted_sql": r[8],
            "rag_context_used": r[9],
            "resolved": r[10],
        }
        for r in dlq_rows
    ]

    return JSONResponse(
        content={
            "pending_migrations": pending_migrations,
            "unresolved_dlq": unresolved_dlq,
        }
    )


# ═══════════════════════════════════════════════════════════════════════════════
# PATCH /dashboard/migration/{id}/review
# ═══════════════════════════════════════════════════════════════════════════════

class MigrationReviewRequest(BaseModel):
    action: str          # "approve" | "reject"
    reviewer_name: str   # name of the person reviewing


# With review_proposal's own limits (20 s) this stays below the CLI's 30 s.
_REVIEW_POOL_TIMEOUT_S = 5.0


@router.patch(
    "/migration/{migration_id}/review",
    summary="Approve or reject a migration",
    responses={
        404: {"description": "No such migration."},
        409: {"description": "Not waiting for review, or the change must not run."},
        503: {"description": "A lock or statement timeout, or no database."},
    },
)
async def review_migration(migration_id: int, body: MigrationReviewRequest) -> JSONResponse:
    """Approve (→ `APPLIED`) or reject (→ `ROLLED_BACK`) a `PENDING_REVIEW` row.

    **Approving a proposed type change runs it**, in one transaction with the log row, and
    returns `executed: true`.  It is checked again first: the table and column must still
    exist, no stored value may be lost, and the new type must hold the value that caused
    the proposal.  Otherwise the answer is 409 and the row stays pending.  Payloads that
    were dead-lettered are not replayed.

    In every other case only the log row changes (`executed: false`): a rejection, whose
    column then gets no further proposals, and a row from an older version, whose DDL had
    already run.

    503 means that the table was in use for too long, the change took too long, or the
    database did not answer.
    """
    if body.action not in ("approve", "reject"):
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
            detail="action must be 'approve' or 'reject'",
        )
    if not body.reviewer_name.strip():
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
            detail="reviewer_name must not be empty",
        )

    # Driver messages can quote stored values: they are neither returned nor logged.
    try:
        async with get_pool().connection(timeout=_REVIEW_POOL_TIMEOUT_S) as conn:
            review = await review_proposal(
                migration_id, approve=body.action == "approve",
                reviewer=body.reviewer_name.strip(), conn=conn,
            )
    except MigrationNotFoundError as exc:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Migration {migration_id} not found.",
        ) from exc
    except ReviewRefusedError as exc:
        logger.info("Review of migration %s refused: %s", migration_id, exc)
        raise HTTPException(status_code=status.HTTP_409_CONFLICT, detail=str(exc)) from exc
    except psycopg.OperationalError as exc:
        logger.error("review_migration failed id=%s: %s", migration_id, type(exc).__name__)
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail=_review_unavailable(exc),
        ) from exc
    except Exception as exc:
        logger.error("review_migration failed id=%s: %s", migration_id, type(exc).__name__)
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail="Failed to review the migration.",
        ) from exc

    if review.executed:                 # committed; never raises for a Redis problem
        await invalidate_schema(review.table_name)
    logger.info(
        "Migration %s %s by %s (executed=%s)",
        migration_id, review.status, review.reviewed_by, review.executed,
    )
    return JSONResponse(
        content={
            "id": migration_id,
            "status": review.status,
            "reviewed_by": review.reviewed_by,
            "executed": review.executed,
        }
    )


def _review_unavailable(exc: psycopg.OperationalError) -> str:
    if isinstance(exc, (psycopg.errors.LockNotAvailable, psycopg.errors.DeadlockDetected)):
        return "The table is in use. Nothing was changed; try again."
    if isinstance(exc, psycopg.errors.QueryCanceled):
        return "The change took too long and was stopped. Nothing was changed."
    # The connection may have been lost during the commit.
    return ("The database is not available. Check whether the migration is still pending "
            "before you try again.")


# ═══════════════════════════════════════════════════════════════════════════════
# PATCH /dashboard/dlq/{id}/resolve
# ═══════════════════════════════════════════════════════════════════════════════

class DLQResolveRequest(BaseModel):
    reviewer_name: str


@router.patch("/dlq/{dlq_id}/resolve", summary="Mark a DLQ entry as resolved")
async def resolve_dlq(dlq_id: int, body: DLQResolveRequest) -> JSONResponse:
    """Set resolved = TRUE on a dlq_ingestion_failures entry."""
    if not body.reviewer_name.strip():
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
            detail="reviewer_name must not be empty",
        )

    try:
        pool = get_pool()
        async with pool.connection() as conn:
            cur = await conn.execute(
                """
                UPDATE dlq_ingestion_failures
                SET resolved = TRUE
                WHERE id = %s
                RETURNING id, resolved
                """,
                (dlq_id,),
            )
            row = await cur.fetchone()

    except Exception as exc:
        logger.error("resolve_dlq failed id=%s: %s", dlq_id, exc)
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail=f"Failed to resolve DLQ entry: {exc}",
        ) from exc

    if row is None:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"DLQ entry {dlq_id} not found.",
        )

    logger.info("DLQ entry %s resolved by %s", dlq_id, body.reviewer_name)

    return JSONResponse(content={"id": row[0], "resolved": row[1]})

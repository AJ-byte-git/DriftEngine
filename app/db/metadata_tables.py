"""
app/db/metadata_tables.py
──────────────────────────
Bootstraps all system/infrastructure tables on application startup.

Rules (docs/architecture/guide.md § Database Interaction Rules):
- This is the ONLY place CREATE TABLE appears for system tables.
- All statements use CREATE TABLE IF NOT EXISTS — safe to run on every startup.
- CREATE EXTENSION IF NOT EXISTS vector is enabled here.
- IVFFlat indexes are created here for vector columns.
- Never routed through ValidationAgent — these are system bootstrap operations.
- User data table bootstrapping lives in app/inspector/catalog.py.
"""

import logging

from psycopg import AsyncConnection

logger = logging.getLogger(__name__)

# Every table created below or by scripts/bootstrap_dashboard_db.sql.  None of them may
# be an ingest target (app/db/identifiers.py).  Add new system tables here too; a test
# compares this set with the DDL.
SYSTEM_TABLES = frozenset({
    "dlq_ingestion_failures",
    "schema_migration_log",
    "column_presence_log",
    "vector_drift_memory",
    "vector_semantic_graph",
    "analysis_sessions",
    "ingestion_jobs",
    "ingestion_job_writes",
})

# ── DDL strings ───────────────────────────────────────────────────────────────
# Defined as module-level constants so they are easy to inspect and test.

_ENABLE_VECTOR_EXTENSION = """
CREATE EXTENSION IF NOT EXISTS vector;
"""

# ── 1. Dead-Letter Queue ──────────────────────────────────────────────────────
_CREATE_DLQ_TABLE = """
CREATE TABLE IF NOT EXISTS dlq_ingestion_failures (
    id                 BIGSERIAL PRIMARY KEY,
    failed_at          TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    target_table       TEXT        NOT NULL,
    raw_payload        JSONB       NOT NULL,
    failure_reason     TEXT        NOT NULL,
    pg_error_message   TEXT,
    pg_traceback       TEXT,
    retry_count        INTEGER     NOT NULL DEFAULT 0,
    last_attempted_sql TEXT,
    rag_context_used   JSONB,
    resolved           BOOLEAN     NOT NULL DEFAULT FALSE
);
"""

# ── 2. Schema Migration Audit Trail ───────────────────────────────────────────
_CREATE_MIGRATION_LOG_TABLE = """
CREATE TABLE IF NOT EXISTS schema_migration_log (
    id                    BIGSERIAL PRIMARY KEY,
    applied_at            TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    table_name            TEXT        NOT NULL,
    ddl_statement         TEXT        NOT NULL,
    drift_type            TEXT        NOT NULL,
    triggered_by_payload  JSONB,
    llm_generated         BOOLEAN     NOT NULL DEFAULT FALSE,
    semantic_note         TEXT,
    rag_context_used      JSONB,
    status                TEXT        NOT NULL DEFAULT 'APPLIED',
    reviewed_by           TEXT
);
"""

# The payload key the DDL is for.  ddl_statement does not always tell: for a TYPE_CONFLICT,
# "ADD COLUMN amount_usd_text" may be about amount or about amount_usd.  NULL in old rows.
_ADD_MIGRATION_LOG_COLUMN_NAME = """
ALTER TABLE schema_migration_log ADD COLUMN IF NOT EXISTS column_name TEXT;
"""

# ── 3. Column Presence / Stale Tracking ──────────────────────────────────────
_CREATE_COLUMN_PRESENCE_LOG_TABLE = """
CREATE TABLE IF NOT EXISTS column_presence_log (
    id            BIGSERIAL PRIMARY KEY,
    table_name    TEXT        NOT NULL,
    column_name   TEXT        NOT NULL,
    first_seen_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    last_seen_at  TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    absent_runs   INTEGER     NOT NULL DEFAULT 0,
    status        TEXT        NOT NULL DEFAULT 'ACTIVE',
    UNIQUE (table_name, column_name)
);
"""

# ── 4. pgvector Drift Memory ─────────────────────────────────────────────────
# record_type values: DRIFT_EVENT | SCHEMA_SNAPSHOT | DLQ_RECORD | VALIDATED_DDL
_CREATE_VECTOR_DRIFT_MEMORY_TABLE = """
CREATE TABLE IF NOT EXISTS vector_drift_memory (
    id          BIGSERIAL   PRIMARY KEY,
    embedding   vector(768) NOT NULL,
    content     TEXT        NOT NULL,
    record_type TEXT        NOT NULL,
    metadata    JSONB,
    created_at  TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
);
"""

# IVFFlat index — lists=100 is appropriate for up to ~1M rows.
# Do not change lists without reviewing pgvector documentation.
_CREATE_VECTOR_DRIFT_MEMORY_INDEX = """
CREATE INDEX IF NOT EXISTS idx_vector_drift_memory_embedding
    ON vector_drift_memory
    USING ivfflat (embedding vector_cosine_ops)
    WITH (lists = 100);
"""

# ── 5. pgvector Semantic Graph ────────────────────────────────────────────────
# relationship_type values: INFERRED_FK | NAMING_PATTERN | SHARED_PREFIX
_CREATE_VECTOR_SEMANTIC_GRAPH_TABLE = """
CREATE TABLE IF NOT EXISTS vector_semantic_graph (
    id                BIGSERIAL          PRIMARY KEY,
    source_table      TEXT               NOT NULL,
    source_column     TEXT               NOT NULL,
    related_table     TEXT               NOT NULL,
    related_column    TEXT               NOT NULL,
    relationship_type TEXT               NOT NULL,
    confidence        DOUBLE PRECISION   NOT NULL,
    embedding         vector(768)        NOT NULL,
    created_at        TIMESTAMPTZ        NOT NULL DEFAULT CURRENT_TIMESTAMP
);
"""

_CREATE_VECTOR_SEMANTIC_GRAPH_INDEX = """
CREATE INDEX IF NOT EXISTS idx_vector_semantic_graph_embedding
    ON vector_semantic_graph
    USING ivfflat (embedding vector_cosine_ops)
    WITH (lists = 100);
"""

# ── 6. Analysis Sessions (for dashboard Gemini analysis) ─────────────────────
_CREATE_ANALYSIS_SESSIONS_TABLE = """
CREATE TABLE IF NOT EXISTS analysis_sessions (
    id BIGSERIAL PRIMARY KEY,
    triggered_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    databases_in_context JSONB NOT NULL,
    tables_in_context JSONB NOT NULL,
    summary TEXT,
    full_response TEXT,
    input_context JSONB
);
"""

_CREATE_ANALYSIS_SESSIONS_INDEX = """
CREATE INDEX IF NOT EXISTS idx_analysis_sessions_triggered_at
    ON analysis_sessions(triggered_at DESC);
"""

# ── 7. Ingestion Jobs (extended architecture — job state, write side) ────────
# Schema per docs/extended-features/plan.md § Layer 5.
_CREATE_INGESTION_JOBS_TABLE = """
CREATE TABLE IF NOT EXISTS ingestion_jobs (
    id              TEXT PRIMARY KEY,
    source_id       TEXT        NOT NULL,
    target_table    TEXT        NOT NULL,
    raw_payload     JSONB       NOT NULL,
    status          TEXT        NOT NULL,
    terminal_status TEXT,
    terminal_reason TEXT,
    enqueued_at     TIMESTAMPTZ DEFAULT NOW(),
    started_at      TIMESTAMPTZ,
    completed_at    TIMESTAMPTZ,
    worker_id       TEXT,
    result          JSONB
);
"""

# "All FAILED jobs in the last hour" — ops dashboard and DLQ queries.
_CREATE_INGESTION_JOBS_STATUS_INDEX = """
CREATE INDEX IF NOT EXISTS idx_ingestion_jobs_status_enqueued
    ON ingestion_jobs (status, enqueued_at DESC);
"""

# "All jobs for a given table, by status" — worker assignment and audit reads.
_CREATE_INGESTION_JOBS_TABLE_INDEX = """
CREATE INDEX IF NOT EXISTS idx_ingestion_jobs_table_status
    ON ingestion_jobs (target_table, status);
"""

# ── 8. Job Writes (at most one stored payload per job, app/db/job_writes.py) ─
# outcome: SUCCESS (detail: the row id) | DLQ (detail: the failure_reason)
_CREATE_INGESTION_JOB_WRITES_TABLE = """
CREATE TABLE IF NOT EXISTS ingestion_job_writes (
    job_id     TEXT        PRIMARY KEY,
    outcome    TEXT        NOT NULL,
    detail     TEXT        NOT NULL,
    written_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
);
"""

# ── Ordered bootstrap sequence ────────────────────────────────────────────────
# Executed in order; every statement is idempotent (IF NOT EXISTS).
_BOOTSTRAP_STEPS: list[tuple[str, str]] = [
    ("enable pgvector extension",         _ENABLE_VECTOR_EXTENSION),
    ("create dlq_ingestion_failures",     _CREATE_DLQ_TABLE),
    ("create schema_migration_log",       _CREATE_MIGRATION_LOG_TABLE),
    ("add schema_migration_log.column_name", _ADD_MIGRATION_LOG_COLUMN_NAME),
    ("create column_presence_log",        _CREATE_COLUMN_PRESENCE_LOG_TABLE),
    ("create vector_drift_memory",        _CREATE_VECTOR_DRIFT_MEMORY_TABLE),
    ("create vector_drift_memory index",  _CREATE_VECTOR_DRIFT_MEMORY_INDEX),
    ("create vector_semantic_graph",      _CREATE_VECTOR_SEMANTIC_GRAPH_TABLE),
    ("create vector_semantic_graph index",_CREATE_VECTOR_SEMANTIC_GRAPH_INDEX),
    ("create analysis_sessions",          _CREATE_ANALYSIS_SESSIONS_TABLE),
    ("create analysis_sessions index",    _CREATE_ANALYSIS_SESSIONS_INDEX),
    ("create ingestion_jobs",             _CREATE_INGESTION_JOBS_TABLE),
    ("create ingestion_jobs status index",_CREATE_INGESTION_JOBS_STATUS_INDEX),
    ("create ingestion_jobs table index", _CREATE_INGESTION_JOBS_TABLE_INDEX),
    ("create ingestion_job_writes",       _CREATE_INGESTION_JOB_WRITES_TABLE),
]


# Arbitrary constant: advisory lock key for the bootstrap transaction.
_BOOTSTRAP_LOCK_ID = 727_433_001


async def bootstrap_metadata_tables(conn: AsyncConnection) -> None:
    """Run all system-table bootstrap DDL against the supplied connection.

    Each step is wrapped in its own savepoint so a failure in one step
    does not silently abort the remainder of the transaction.  The outer
    transaction is committed once all steps succeed.

    Args:
        conn: An open psycopg3 AsyncConnection.  The caller is responsible
              for obtaining it from the pool via get_connection().
    """
    logger.info("Bootstrapping system metadata tables.")

    async with conn.transaction():
        # The app and the worker both bootstrap at startup.  CREATE ... IF NOT EXISTS
        # is not safe against a concurrent identical CREATE, so take turns.
        await conn.execute("SELECT pg_advisory_xact_lock(%s)", (_BOOTSTRAP_LOCK_ID,))
        for label, ddl in _BOOTSTRAP_STEPS:
            logger.debug("Bootstrap step: %s", label)
            await conn.execute(ddl)

    logger.info("System metadata tables bootstrap complete.")

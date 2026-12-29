"""
tests/conftest.py
──────────────────
Shared pytest fixtures for the full test suite.

Provides:
  - db_conn         : psycopg3 AsyncConnection to the test DB (auto-rollback per test)
  - drop_table      : helper that drops a named table inside the test transaction
  - mock_embed      : patches app.semantic.embeddings.embed to return [0.1]*768
  - full_db_conn    : non-rollback connection used for integration tests that need
                      committed state across multiple graph nodes
  - _isolate_redis  : AUTOUSE — every test runs with settings.redis_url pointed at
                      TEST_REDIS_URL (DB 15), a fresh app.cache client, and DB 15
                      flushed before and after (no breaker state leaks between tests)

Environment:
  Tests require a real PostgreSQL 16 + pgvector instance.
  Set TEST_POSTGRES_DSN in the environment (or .env.test).
  Default: postgresql://etl_user:etl_pass@localhost:5433/etl_test
  Redis: TEST_REDIS_URL (default redis://localhost:6380/15).  Never DB 0 (the
  live app container uses it), never host port 6379 (foreign container).
"""

from __future__ import annotations

import logging
import os
from unittest.mock import AsyncMock, patch
from urllib.parse import urlparse

import psycopg
import pytest
import pytest_asyncio
import redis as redis_sync

# ── Test DSN ──────────────────────────────────────────────────────────────────
TEST_DSN = os.getenv(
    "TEST_POSTGRES_DSN",
    "postgresql://etl_user:etl_pass@localhost:5433/etl_test",
)

# ── Test Redis (plan.md Amendment A7) ─────────────────────────────────────────
TEST_REDIS_URL = os.getenv("TEST_REDIS_URL", "redis://localhost:6380/15")

_log = logging.getLogger(__name__)


def _check_test_redis_url(url: str) -> None:
    """Refuse any Redis URL that could touch live or foreign data."""
    parsed = urlparse(url)
    db_part = (parsed.path or "").lstrip("/")
    db = int(db_part) if db_part else 0
    if db == 0:
        raise pytest.UsageError(f"TEST_REDIS_URL must not use DB 0 (live app data): {url}")
    if (parsed.port or 6379) == 6379:  # no port → Redis default 6379
        raise pytest.UsageError(
            f"TEST_REDIS_URL must name a port other than 6379 (foreign Redis): {url}"
        )


_check_test_redis_url(TEST_REDIS_URL)

# Sync client used only for FLUSHDB on the test DB.  A sync client has no event
# loop affinity, so it works for function-loop and session-loop tests alike.
_flush_client = redis_sync.Redis.from_url(
    TEST_REDIS_URL, socket_connect_timeout=1, socket_timeout=1
)
_redis_unreachable_logged = False


def _flush_test_redis() -> None:
    """FLUSHDB on the test DB.  Silently skipped if Redis is unreachable."""
    global _redis_unreachable_logged
    try:
        _flush_client.flushdb()
    except redis_sync.RedisError as exc:
        if not _redis_unreachable_logged:
            _redis_unreachable_logged = True
            _log.warning("test Redis %s unreachable (%s) — FLUSHDB skipped", TEST_REDIS_URL, exc)


@pytest.fixture(autouse=True)
def _isolate_redis(monkeypatch):
    """Per-test Redis isolation (autouse).

    - settings.redis_url → TEST_REDIS_URL (DB 15) for the whole test, so nothing
      under test can reach DB 0.
    - app.cache's client singleton is dropped before and after the test, so no
      client bound to another URL / event loop survives into the next test.
    - DB 15 is flushed before and after, so circuit-breaker state never leaks.
    - If Redis is down, tests that don't use it are unaffected.
    """
    from app import cache  # noqa: PLC0415
    from app.config import settings  # noqa: PLC0415

    monkeypatch.setattr(settings, "redis_url", TEST_REDIS_URL)
    cache._client = None
    _flush_test_redis()
    try:
        yield
    finally:
        cache._client = None
        _flush_test_redis()

# Fixed mock vectors — always 768-dim.
MOCK_EMBED_VECTOR: list[float] = [0.1] * 768
MOCK_EMBED_MODEL: str = "gemini"


# ═══════════════════════════════════════════════════════════════════════════════
# DB connection — auto-rollback (unit / component tests)
# ═══════════════════════════════════════════════════════════════════════════════

@pytest_asyncio.fixture(scope="function")
async def db_conn():
    """Yield a psycopg3 AsyncConnection to the test database.

    Each test body runs inside a BEGIN that is rolled back on exit, keeping
    tests fully isolated without manual truncation.

    Bootstraps pgvector extension and column_presence_log on every connection
    so individual test modules don't need to manage these themselves.
    """
    conn = await psycopg.AsyncConnection.connect(TEST_DSN, autocommit=False)

    # Idempotent bootstrap — safe to run on every test connection.
    await conn.execute("CREATE EXTENSION IF NOT EXISTS vector")
    await conn.execute("""
        CREATE TABLE IF NOT EXISTS column_presence_log (
            id            BIGSERIAL    PRIMARY KEY,
            table_name    TEXT         NOT NULL,
            column_name   TEXT         NOT NULL,
            first_seen_at TIMESTAMPTZ  NOT NULL DEFAULT CURRENT_TIMESTAMP,
            last_seen_at  TIMESTAMPTZ  NOT NULL DEFAULT CURRENT_TIMESTAMP,
            absent_runs   INTEGER      NOT NULL DEFAULT 0,
            status        TEXT         NOT NULL DEFAULT 'ACTIVE',
            UNIQUE (table_name, column_name)
        )
    """)
    await conn.commit()

    await conn.execute("BEGIN")
    try:
        yield conn
    finally:
        await conn.execute("ROLLBACK")
        await conn.close()


# ═══════════════════════════════════════════════════════════════════════════════
# DB connection — committed state (integration tests)
# ═══════════════════════════════════════════════════════════════════════════════

@pytest_asyncio.fixture(scope="function")
async def full_db_conn():
    """Yield a psycopg3 AsyncConnection that commits between steps.

    Used by integration tests where graph nodes need to see each other's
    committed writes (e.g. InspectorAgent bootstrap → ExecutionAgent INSERT).

    The fixture drops all test-created tables on teardown to clean up.
    Tables created during the test are tracked via a list populated by the
    fixture itself — integration tests register tables they create.
    """
    conn = await psycopg.AsyncConnection.connect(TEST_DSN, autocommit=False)

    # Full system table bootstrap.
    await conn.execute("CREATE EXTENSION IF NOT EXISTS vector")
    for ddl in _SYSTEM_TABLE_DDLS:
        await conn.execute(ddl)
    await conn.commit()

    created_tables: list[str] = []
    conn._test_created_tables = created_tables  # type: ignore[attr-defined]

    try:
        yield conn
    finally:
        # Best-effort cleanup of user tables created during the test.
        for tbl in reversed(created_tables):
            try:
                await conn.execute(f"DROP TABLE IF EXISTS {tbl} CASCADE")
            except Exception:
                pass
        try:
            await conn.commit()
        except Exception:
            pass
        await conn.close()


_SYSTEM_TABLE_DDLS = [
    """
    CREATE TABLE IF NOT EXISTS column_presence_log (
        id            BIGSERIAL    PRIMARY KEY,
        table_name    TEXT         NOT NULL,
        column_name   TEXT         NOT NULL,
        first_seen_at TIMESTAMPTZ  NOT NULL DEFAULT CURRENT_TIMESTAMP,
        last_seen_at  TIMESTAMPTZ  NOT NULL DEFAULT CURRENT_TIMESTAMP,
        absent_runs   INTEGER      NOT NULL DEFAULT 0,
        status        TEXT         NOT NULL DEFAULT 'ACTIVE',
        UNIQUE (table_name, column_name)
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS dlq_ingestion_failures (
        id                 BIGSERIAL    PRIMARY KEY,
        failed_at          TIMESTAMPTZ  NOT NULL DEFAULT CURRENT_TIMESTAMP,
        target_table       TEXT         NOT NULL,
        raw_payload        JSONB        NOT NULL,
        failure_reason     TEXT         NOT NULL,
        pg_error_message   TEXT,
        pg_traceback       TEXT,
        retry_count        INTEGER      NOT NULL DEFAULT 0,
        last_attempted_sql TEXT,
        rag_context_used   JSONB,
        resolved           BOOLEAN      NOT NULL DEFAULT FALSE
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS schema_migration_log (
        id                    BIGSERIAL    PRIMARY KEY,
        applied_at            TIMESTAMPTZ  NOT NULL DEFAULT CURRENT_TIMESTAMP,
        table_name            TEXT         NOT NULL,
        ddl_statement         TEXT         NOT NULL,
        drift_type            TEXT         NOT NULL,
        triggered_by_payload  JSONB,
        llm_generated         BOOLEAN      NOT NULL DEFAULT FALSE,
        semantic_note         TEXT,
        rag_context_used      JSONB,
        status                TEXT         NOT NULL DEFAULT 'APPLIED',
        reviewed_by           TEXT
    )
    """,
    "ALTER TABLE schema_migration_log ADD COLUMN IF NOT EXISTS column_name TEXT",
    """
    CREATE TABLE IF NOT EXISTS vector_drift_memory (
        id          BIGSERIAL    PRIMARY KEY,
        embedding   vector(768)  NOT NULL,
        content     TEXT         NOT NULL,
        record_type TEXT         NOT NULL,
        metadata    JSONB,
        created_at  TIMESTAMPTZ  NOT NULL DEFAULT CURRENT_TIMESTAMP
    )
    """,
    """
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
    )
    """,
    """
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
    )
    """,
    """
    CREATE INDEX IF NOT EXISTS idx_ingestion_jobs_status_enqueued
        ON ingestion_jobs (status, enqueued_at DESC)
    """,
    """
    CREATE INDEX IF NOT EXISTS idx_ingestion_jobs_table_status
        ON ingestion_jobs (target_table, status)
    """,
    """
    CREATE TABLE IF NOT EXISTS ingestion_job_writes (
        job_id     TEXT        PRIMARY KEY,
        outcome    TEXT        NOT NULL,
        detail     TEXT        NOT NULL,
        written_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
    )
    """,
]


# ═══════════════════════════════════════════════════════════════════════════════
# Table cleanup helper
# ═══════════════════════════════════════════════════════════════════════════════

@pytest_asyncio.fixture(scope="function")
async def drop_table(db_conn):
    """Return a coroutine that drops a table by name within the test transaction."""
    async def _drop(table_name: str) -> None:
        await db_conn.execute(f"DROP TABLE IF EXISTS {table_name} CASCADE")

    yield _drop


# ═══════════════════════════════════════════════════════════════════════════════
# mock_embed — no real Gemini or sentence-transformers calls
# ═══════════════════════════════════════════════════════════════════════════════

@pytest.fixture()
def mock_embed():
    """Patch app.semantic.embeddings.embed to return a fixed 768-dim vector.

    Returns (MOCK_EMBED_VECTOR, "gemini") for every call.
    No real API call is made.

    Usage::

        def test_something(mock_embed):
            # embed() is patched for the duration of this test
            ...
    """
    with patch(
        "app.semantic.embeddings.embed",
        new=AsyncMock(return_value=(MOCK_EMBED_VECTOR, MOCK_EMBED_MODEL)),
    ) as mock:
        yield mock


@pytest.fixture()
def mock_embed_unavailable():
    """Patch embed to raise EmbeddingUnavailableError — tests degraded path."""
    from app.semantic.embeddings import EmbeddingUnavailableError
    with patch(
        "app.semantic.embeddings.embed",
        new=AsyncMock(side_effect=EmbeddingUnavailableError("mocked unavailable")),
    ) as mock:
        yield mock

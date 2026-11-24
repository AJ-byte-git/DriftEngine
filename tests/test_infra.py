"""
tests/test_infra.py
────────────────────
Extended-architecture Phase 1 (infrastructure) tests:

  - primary / replica connection pools (CQRS read-only boundary)
  - ingestion_jobs table + indexes
  - GraphState extensions (TerminalStatus, source_id, job_id, db_reachable)
  - MemoryAgent DB_UNAVAILABLE branch
  - Redis client helper (real Redis on localhost:6380, DB 15 only)

Environment:
  Postgres : TEST_POSTGRES_DSN        (default etl_test on localhost:5433)
  Redis    : TEST_REDIS_URL           (default redis://localhost:6380/15)
  Never DB 0, never host ports 5432 / 6379 (foreign containers).
"""

from __future__ import annotations

import logging
import socket
from types import SimpleNamespace
from typing import get_args, get_type_hints
from unittest.mock import MagicMock, patch

import psycopg
import pytest
import pytest_asyncio
from psycopg import errors as pg_errors

from app import cache
from app.db import connection as db_connection
from app.db.metadata_tables import bootstrap_metadata_tables
from app.graph.nodes.memory_node import memory_node
from app.graph.state import GraphState, TerminalStatus

from tests.conftest import TEST_DSN, TEST_REDIS_URL


# ═══════════════════════════════════════════════════════════════════════════════
# Pools
# ═══════════════════════════════════════════════════════════════════════════════

@pytest_asyncio.fixture
async def pools(monkeypatch):
    """Run the real init_pool()/close_pool() against the test database.

    `settings` inside app.db.connection is swapped for a stub pointing at
    TEST_DSN (the host `.env` targets etl_db, not etl_test).  Any pool another
    module left in the module globals is saved and restored afterwards.
    """
    monkeypatch.setattr(
        db_connection,
        "settings",
        SimpleNamespace(postgres_dsn=TEST_DSN, effective_replica_dsn=TEST_DSN),
    )
    saved = (db_connection.primary_pool, db_connection.replica_pool)
    db_connection.primary_pool = None
    db_connection.replica_pool = None

    await db_connection.init_pool()
    try:
        async with db_connection.get_connection() as conn:
            await bootstrap_metadata_tables(conn)
            await conn.commit()
        yield db_connection
    finally:
        await db_connection.close_pool()
        db_connection.primary_pool, db_connection.replica_pool = saved


_INSERT_JOB = (
    "INSERT INTO ingestion_jobs (id, source_id, target_table, raw_payload, status) "
    "VALUES ('infra-test-job', 'default', 'infra_test', '{}'::jsonb, 'PENDING')"
)


class TestPools:

    async def test_pool_sizes(self, pools):
        assert pools.primary_pool.min_size == 2
        assert pools.primary_pool.max_size == 10
        assert pools.replica_pool.min_size == 2
        assert pools.replica_pool.max_size == 20
        assert pools.primary_pool is not pools.replica_pool

    async def test_replica_write_rejected_with_25006(self, pools):
        async with pools.get_replica_connection() as conn:
            with pytest.raises(pg_errors.ReadOnlySqlTransaction) as excinfo:
                await conn.execute(_INSERT_JOB)
            assert excinfo.value.sqlstate == "25006"
            await conn.rollback()

    async def test_replica_session_is_read_only(self, pools):
        async with pools.get_replica_connection() as conn:
            cur = await conn.execute("SHOW default_transaction_read_only")
            assert (await cur.fetchone())[0] == "on"

    async def test_primary_write_succeeds_then_rolled_back(self, pools):
        async with pools.get_pool().connection() as conn:
            await conn.execute(_INSERT_JOB)  # must not raise
            cur = await conn.execute(
                "SELECT count(*) FROM ingestion_jobs WHERE id = 'infra-test-job'"
            )
            assert (await cur.fetchone())[0] == 1
            await conn.rollback()
        async with pools.get_connection() as conn:
            cur = await conn.execute(
                "SELECT count(*) FROM ingestion_jobs WHERE id = 'infra-test-job'"
            )
            assert (await cur.fetchone())[0] == 0

    async def test_get_connection_and_get_pool_use_primary(self, pools):
        assert pools.get_pool() is pools.primary_pool
        assert pools.get_replica_pool() is pools.replica_pool
        async with pools.get_connection() as conn:
            cur = await conn.execute("SHOW default_transaction_read_only")
            assert (await cur.fetchone())[0] == "off"
            await conn.execute(_INSERT_JOB)  # a write works => primary
            await conn.rollback()

    async def test_getters_raise_before_init(self, monkeypatch):
        monkeypatch.setattr(db_connection, "primary_pool", None)
        monkeypatch.setattr(db_connection, "replica_pool", None)
        with pytest.raises(RuntimeError):
            db_connection.get_pool()
        with pytest.raises(RuntimeError):
            db_connection.get_replica_pool()


# ═══════════════════════════════════════════════════════════════════════════════
# ingestion_jobs table
# ═══════════════════════════════════════════════════════════════════════════════

_INGESTION_JOBS_COLUMNS = {
    "id", "source_id", "target_table", "raw_payload", "status",
    "terminal_status", "terminal_reason", "enqueued_at", "started_at",
    "completed_at", "worker_id", "result",
}


class TestIngestionJobsTable:

    async def test_table_has_all_12_columns(self, pools):
        async with pools.get_connection() as conn:
            cur = await conn.execute(
                "SELECT column_name FROM information_schema.columns "
                "WHERE table_schema = 'public' AND table_name = 'ingestion_jobs'"
            )
            cols = {r[0] for r in await cur.fetchall()}
        assert len(cols) == 12
        assert cols == _INGESTION_JOBS_COLUMNS

    async def test_both_indexes_exist(self, pools):
        async with pools.get_connection() as conn:
            cur = await conn.execute(
                "SELECT indexname, indexdef FROM pg_indexes "
                "WHERE tablename = 'ingestion_jobs'"
            )
            idx = {r[0]: r[1] for r in await cur.fetchall()}
        assert "idx_ingestion_jobs_status_enqueued" in idx
        assert "(status, enqueued_at DESC)" in idx["idx_ingestion_jobs_status_enqueued"]
        assert "idx_ingestion_jobs_table_status" in idx
        assert "(target_table, status)" in idx["idx_ingestion_jobs_table_status"]

    async def test_bootstrap_is_idempotent(self, pools):
        async with pools.get_connection() as conn:
            await bootstrap_metadata_tables(conn)
            await bootstrap_metadata_tables(conn)
            await conn.commit()


# ═══════════════════════════════════════════════════════════════════════════════
# GraphState / TerminalStatus
# ═══════════════════════════════════════════════════════════════════════════════

class TestGraphStateExtensions:

    def test_terminal_status_has_exactly_four_values(self):
        assert set(get_args(TerminalStatus)) == {
            "SUCCESS", "DLQ", "PENDING_REVIEW", "DB_UNAVAILABLE",
        }
        assert len(get_args(TerminalStatus)) == 4

    def test_new_fields_declared(self):
        hints = get_type_hints(GraphState)
        assert hints["source_id"] is str
        assert hints["job_id"] is str
        assert hints["db_reachable"] is bool

    def test_terminal_status_field_is_typed(self):
        hints = get_type_hints(GraphState)
        assert hints["terminal_status"] == TerminalStatus | None

    def test_route_after_healing_handles_every_terminal_status(self):
        from app.graph.supervisor import route_after_healing  # noqa: PLC0415

        for status in get_args(TerminalStatus):
            assert route_after_healing({"terminal_status": status, "heal_attempts": 0}) == "memory"
        # No terminal status yet and retries left -> keep healing.
        assert route_after_healing({"terminal_status": None, "heal_attempts": 0}) == "healing"


# ═══════════════════════════════════════════════════════════════════════════════
# MemoryAgent — DB_UNAVAILABLE
# ═══════════════════════════════════════════════════════════════════════════════

class TestMemoryDbUnavailable:

    def _state(self) -> dict:
        return {
            "payload": {"order_id": 1},
            "target_table": "infra_orders",
            "source_id": "default",
            "job_id": "job-db-unavailable-123",
            "db_reachable": False,
            "drift_report": None,
            "semantic_context": None,
            "ddl_proposal": None,
            "validation_result": None,
            "insert_statement": None,
            "execution_error": None,
            "heal_attempts": 0,
            "last_heal_sql": None,
            "memory_written": False,
            "terminal_status": "DB_UNAVAILABLE",
            "terminal_reason": "primary unreachable",
        }

    async def test_no_connection_acquired_and_memory_not_written(self, caplog):
        with patch("app.graph.nodes.memory_node.get_connection") as get_conn, \
             patch("app.graph.nodes.memory_node.write_embedding") as write_emb, \
             patch("app.graph.nodes.memory_node.write_semantic_graph_entry") as write_graph, \
             caplog.at_level(logging.WARNING, logger="app.graph.nodes.memory_node"):
            result = await memory_node(self._state())

        assert result["memory_written"] is False
        assert result["terminal_status"] == "DB_UNAVAILABLE"
        get_conn.assert_not_called()
        write_emb.assert_not_called()
        write_graph.assert_not_called()
        # Warning carries job_id and table.
        assert any(
            "job-db-unavailable-123" in r.getMessage() and "infra_orders" in r.getMessage()
            for r in caplog.records
        )

    async def test_never_raises_even_if_connection_would_explode(self):
        boom = MagicMock(side_effect=RuntimeError("must not be called"))
        with patch("app.graph.nodes.memory_node.get_connection", boom):
            result = await memory_node(self._state())
        assert result["memory_written"] is False
        boom.assert_not_called()

    async def test_missing_job_id_does_not_raise(self):
        state = self._state()
        del state["job_id"]
        with patch("app.graph.nodes.memory_node.get_connection") as get_conn:
            result = await memory_node(state)
        assert result["memory_written"] is False
        get_conn.assert_not_called()


# ═══════════════════════════════════════════════════════════════════════════════
# Redis (real container on host port 6380, DB 15 only)
# ═══════════════════════════════════════════════════════════════════════════════

@pytest_asyncio.fixture
async def redis15():
    """Real Redis client on DB 15, flushed before and after every test.

    The autouse ``_isolate_redis`` fixture (tests/conftest.py) has already pointed
    ``settings.redis_url`` at TEST_REDIS_URL and dropped any previous client; this
    fixture adds the in-loop flush and closes the client on the test's own loop.
    """
    assert TEST_REDIS_URL.rstrip("/").endswith("/15"), "Redis tests must use DB 15"
    assert ":6379" not in TEST_REDIS_URL, "6379 is a foreign Redis — never use it"

    client = cache.get_redis()
    assert client.connection_pool.connection_kwargs["db"] == 15
    await client.flushdb()
    try:
        yield client
    finally:
        await client.flushdb()
        await cache.close_redis()


class TestRedis:

    async def test_ping_redis_true(self, redis15):
        assert await cache.ping_redis() is True

    async def test_get_redis_is_lazy_singleton(self, redis15):
        assert cache.get_redis() is cache.get_redis()

    async def test_set_get_and_expire(self, redis15):
        await redis15.set("infra:k", "v")
        assert await redis15.get("infra:k") == "v"  # decode_responses=True -> str

        await redis15.set("infra:ttl", "x", ex=30)
        assert 0 < await redis15.ttl("infra:ttl") <= 30

        await redis15.set("infra:gone", "x")
        assert await redis15.pexpire("infra:gone", 100) is True
        import asyncio  # noqa: PLC0415
        await asyncio.sleep(0.3)
        assert await redis15.get("infra:gone") is None

    async def test_flushdb_fixture_isolates_tests(self, redis15):
        # Key written by test_set_get_and_expire must not leak into this test.
        assert await redis15.get("infra:k") is None
        assert await redis15.dbsize() == 0

    async def test_ping_redis_false_on_closed_port_without_raising(self, monkeypatch):
        with socket.socket() as s:  # grab a free port, then close it => nothing listens
            s.bind(("127.0.0.1", 0))
            closed_port = s.getsockname()[1]
        monkeypatch.setattr(
            cache, "settings",
            SimpleNamespace(redis_url=f"redis://127.0.0.1:{closed_port}/15"),
        )
        monkeypatch.setattr(cache, "_client", None)
        try:
            assert await cache.ping_redis() is False
        finally:
            await cache.close_redis()

    async def test_close_redis_is_idempotent(self, redis15):
        await cache.close_redis()
        await cache.close_redis()  # second call is a no-op
        assert cache._client is None

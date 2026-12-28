"""
tests/test_connectivity_guard.py
────────────────────────────────
Extended-architecture Phase 4: primary connectivity guard + supervisor rewiring.

  - app/resilience/connectivity_guard.py    check_primary()
  - app/graph/nodes/connectivity_guard_node  node contract
  - app/graph/supervisor.py                  guard is the entry node;
                                             DB_UNAVAILABLE → END directly

Outages are simulated — the driftengine containers are never stopped:
  - a pool pointed at a closed port (localhost:1),
  - a monkeypatched probe / check_primary.
Postgres: TEST_POSTGRES_DSN (etl_test on localhost:5433).  No LLM / embedding
API is called (memory_node's embed is patched on the one full-graph run).
"""

from __future__ import annotations

import asyncio
import logging
import re
import time
from unittest.mock import AsyncMock
from uuid import uuid4

import psycopg
import psycopg_pool
import pytest
import pytest_asyncio

from app.config import Settings, settings
from app.db import connection as db_connection
from app.db.metadata_tables import bootstrap_metadata_tables
from app.graph import supervisor
from app.graph.nodes import connectivity_guard_node as guard_node_mod
from app.graph.nodes import memory_node as memory_node_mod
from app.graph.nodes.connectivity_guard_node import connectivity_guard_node
from app.graph.supervisor import compiled, route_after_guard
from app.resilience import connectivity_guard as guard_mod
from app.resilience.connectivity_guard import check_primary

from tests.conftest import MOCK_EMBED_VECTOR, TEST_DSN

_PLAIN_DSN = TEST_DSN.replace("postgresql+psycopg://", "postgresql://")
_CLOSED_PORT_DSN = "postgresql://etl_user:etl_pass@localhost:1/etl_test?connect_timeout=1"


# ═══════════════════════════════════════════════════════════════════════════════
# Fixtures
# ═══════════════════════════════════════════════════════════════════════════════

@pytest_asyncio.fixture
async def live_primary(monkeypatch):
    """A real primary pool on etl_test (5433), installed as primary_pool."""
    pool = psycopg_pool.AsyncConnectionPool(
        conninfo=_PLAIN_DSN, min_size=1, max_size=4, open=False,
    )
    await pool.open(wait=True, timeout=10)
    monkeypatch.setattr(db_connection, "primary_pool", pool)
    try:
        yield pool
    finally:
        await pool.close()


@pytest_asyncio.fixture
async def dead_primary(monkeypatch):
    """A primary pool pointed at a closed port — every connection attempt fails."""
    logging.getLogger("psycopg.pool").setLevel(logging.CRITICAL)  # reconnect noise
    pool = psycopg_pool.AsyncConnectionPool(
        conninfo=_CLOSED_PORT_DSN, min_size=1, max_size=1, open=False,
    )
    await pool.open(wait=False)
    monkeypatch.setattr(db_connection, "primary_pool", pool)
    try:
        yield pool
    finally:
        await pool.close()


def _state(table: str, payload: dict | None = None) -> dict:
    return {
        "payload": payload or {"note": "hello"},
        "target_table": table,
        "source_id": "default",
        "job_id": str(uuid4()),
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
        "terminal_status": None,
        "terminal_reason": None,
    }


_WRITE_TABLES = {
    "schema_migration_log": "table_name",
    "dlq_ingestion_failures": "target_table",
    "vector_drift_memory": "metadata->>'table'",
}


async def _row_counts(table: str) -> dict[str, tuple[int, int]]:
    """(total rows, rows for *table*) in each write-side system table."""
    counts: dict[str, tuple[int, int]] = {}
    async with await psycopg.AsyncConnection.connect(_PLAIN_DSN, autocommit=True) as conn:
        for sys_table, key_expr in _WRITE_TABLES.items():
            cur = await conn.execute(
                f"SELECT count(*), count(*) FILTER (WHERE {key_expr} = %s) FROM {sys_table}",
                (table,),
            )
            counts[sys_table] = tuple(await cur.fetchone())  # type: ignore[assignment]
    return counts


async def _cleanup_table(table: str) -> None:
    async with await psycopg.AsyncConnection.connect(_PLAIN_DSN, autocommit=True) as conn:
        await conn.execute(f"DROP TABLE IF EXISTS {table} CASCADE")
        await conn.execute("DELETE FROM vector_drift_memory WHERE metadata->>'table' = %s", (table,))
        await conn.execute(
            "DELETE FROM vector_semantic_graph WHERE source_table = %s OR related_table = %s",
            (table, table),
        )
        await conn.execute("DELETE FROM schema_migration_log WHERE table_name = %s", (table,))
        await conn.execute("DELETE FROM dlq_ingestion_failures WHERE target_table = %s", (table,))
        await conn.execute("DELETE FROM column_presence_log WHERE table_name = %s", (table,))
        await conn.execute(
            "DELETE FROM ingestion_job_writes WHERE job_id IN "
            "(SELECT id FROM ingestion_jobs WHERE target_table = %s)", (table,))
        await conn.execute("DELETE FROM ingestion_jobs WHERE target_table = %s", (table,))


def _install_spies(monkeypatch) -> list[str]:
    """Wrap inspector_node / memory_node in the supervisor module; return the call log.

    build_graph() reads these module globals, so a graph built afterwards runs
    the spies.
    """
    calls: list[str] = []
    real_inspector, real_memory = supervisor.inspector_node, supervisor.memory_node

    async def inspector_spy(state):
        calls.append("inspector")
        return await real_inspector(state)

    async def memory_spy(state):
        calls.append("memory")
        return await real_memory(state)

    monkeypatch.setattr(supervisor, "inspector_node", inspector_spy)
    monkeypatch.setattr(supervisor, "memory_node", memory_spy)
    return calls


async def _bootstrap(pool) -> None:
    async with pool.connection() as conn:
        await bootstrap_metadata_tables(conn)


# ═══════════════════════════════════════════════════════════════════════════════
# check_primary()
# ═══════════════════════════════════════════════════════════════════════════════

class TestCheckPrimary:

    def test_guard_timeout_default_is_two_seconds(self):
        assert Settings.model_fields["guard_timeout_s"].default == 2.0

    async def test_true_on_live_primary(self, live_primary):
        assert await check_primary() is True
        assert await check_primary(0.5) is True

    async def test_false_within_timeout_on_closed_port(self, dead_primary, monkeypatch):
        monkeypatch.setattr(settings, "guard_timeout_s", 0.5)
        started = time.monotonic()
        assert await check_primary() is False
        assert time.monotonic() - started < 0.5 + 0.5

    async def test_false_within_default_timeout_on_closed_port(self, dead_primary):
        started = time.monotonic()
        assert await check_primary() is False  # settings.guard_timeout_s = 2.0
        assert time.monotonic() - started < settings.guard_timeout_s + 0.6

    async def test_timeout_covers_the_query_too(self, monkeypatch):
        async def _hanging_probe(timeout_s):
            await asyncio.sleep(10)  # e.g. SELECT 1 never answers

        monkeypatch.setattr(guard_mod, "_probe", _hanging_probe)
        started = time.monotonic()
        assert await check_primary(0.3) is False
        assert time.monotonic() - started < 0.3 + 0.4

    async def test_uses_postgres_dsn_when_pool_not_initialised(self, monkeypatch):
        monkeypatch.setattr(db_connection, "primary_pool", None)
        monkeypatch.setattr(settings, "postgres_dsn", TEST_DSN)
        assert await check_primary(2.0) is True
        monkeypatch.setattr(settings, "postgres_dsn", _CLOSED_PORT_DSN)
        started = time.monotonic()
        assert await check_primary(0.5) is False
        assert time.monotonic() - started < 0.5 + 0.5

    async def test_true_while_pool_fully_checked_out(self, live_primary):
        """F2: the guard opens its own connection — a saturated pool is not an outage."""
        held = [await live_primary.getconn() for _ in range(live_primary.max_size)]
        try:
            assert live_primary.get_stats()["pool_available"] == 0
            started = time.monotonic()
            assert await check_primary(1.0) is True
            assert time.monotonic() - started < 1.0
        finally:
            for conn in held:
                await live_primary.putconn(conn)

    async def test_probe_does_not_borrow_from_pool(self, live_primary, monkeypatch):
        async def _no_borrow(*args, **kwargs):
            raise AssertionError("guard must not use the pool")

        monkeypatch.setattr(live_primary, "getconn", _no_borrow)
        monkeypatch.setattr(live_primary, "connection", _no_borrow)
        assert await check_primary(1.0) is True

    async def test_one_probe_no_retry(self, monkeypatch):
        probe = AsyncMock(side_effect=OSError("connection refused"))
        monkeypatch.setattr(guard_mod, "_probe", probe)
        assert await check_primary(0.5) is False
        assert probe.await_count == 1

    @pytest.mark.parametrize("exc", [RuntimeError("x"), psycopg.OperationalError("y"),
                                     psycopg_pool.PoolTimeout("z"), ValueError("w")])
    async def test_never_raises(self, monkeypatch, exc):
        monkeypatch.setattr(guard_mod, "_probe", AsyncMock(side_effect=exc))
        assert await check_primary(0.5) is False

    async def test_logs_partition_event_with_timestamp(self, monkeypatch, caplog):
        monkeypatch.setattr(guard_mod, "_probe", AsyncMock(side_effect=OSError("refused")))
        with caplog.at_level(logging.WARNING, logger="app.resilience.connectivity_guard"):
            assert await check_primary(0.5) is False
        msgs = [r.getMessage() for r in caplog.records
                if r.name == "app.resilience.connectivity_guard" and r.levelno == logging.WARNING]
        assert len(msgs) == 1
        assert "PARTITION EVENT" in msgs[0]
        assert re.search(r"\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}\.\d{3}\+00:00", msgs[0])


# ═══════════════════════════════════════════════════════════════════════════════
# connectivity_guard_node
# ═══════════════════════════════════════════════════════════════════════════════

class TestGuardNode:

    async def test_success_sets_db_reachable_only(self, live_primary):
        state = _state("guard_node_t")
        result = await connectivity_guard_node(state)
        assert result["db_reachable"] is True
        assert result["terminal_status"] is None
        assert result["terminal_reason"] is None
        assert {k: v for k, v in result.items() if k != "db_reachable"} == {
            k: v for k, v in state.items() if k != "db_reachable"
        }

    async def test_failure_sets_db_unavailable(self, dead_primary, monkeypatch):
        monkeypatch.setattr(settings, "guard_timeout_s", 0.5)
        result = await connectivity_guard_node(_state("guard_node_t"))
        assert result["db_reachable"] is False
        assert result["terminal_status"] == "DB_UNAVAILABLE"
        assert result["terminal_reason"].startswith("DB_UNAVAILABLE")

    async def test_passes_configured_timeout(self, monkeypatch):
        check = AsyncMock(return_value=True)
        monkeypatch.setattr(guard_node_mod, "check_primary", check)
        monkeypatch.setattr(settings, "guard_timeout_s", 1.25)
        await connectivity_guard_node(_state("guard_node_t"))
        check.assert_awaited_once_with(1.25)

    async def test_never_raises(self, monkeypatch):
        monkeypatch.setattr(guard_node_mod, "check_primary",
                            AsyncMock(side_effect=RuntimeError("bug")))
        result = await connectivity_guard_node(_state("guard_node_t"))
        assert result["terminal_status"] == "DB_UNAVAILABLE"
        assert result["db_reachable"] is False


# ═══════════════════════════════════════════════════════════════════════════════
# Supervisor rewiring
# ═══════════════════════════════════════════════════════════════════════════════

class TestSupervisorShape:

    def test_route_after_guard_handles_every_terminal_status(self):
        assert route_after_guard({"terminal_status": "DB_UNAVAILABLE"}) == "end"
        for status in ("SUCCESS", "DLQ", "PENDING_REVIEW", None):
            assert route_after_guard({"terminal_status": status}) == "inspector"

    def test_graph_has_eight_nodes_and_guard_entry(self):
        g = compiled.get_graph()
        nodes = {n for n in g.nodes if not n.startswith("__")}
        assert nodes == {
            "connectivity_guard", "inspector", "semantic", "ddl",
            "validation", "execution", "healing", "memory",
        }
        edges = {(e.source, e.target, e.conditional) for e in g.edges}
        assert edges == {
            ("__start__", "connectivity_guard", False),
            ("connectivity_guard", "inspector", True),
            ("connectivity_guard", "__end__", True),
            # unchanged from before Phase 4:
            ("inspector", "semantic", True),
            ("inspector", "ddl", True),
            ("inspector", "execution", True),
            ("inspector", "memory", True),
            ("semantic", "ddl", False),
            # decision 25 (F1): ddl → validation | memory
            ("ddl", "validation", True),
            ("ddl", "memory", True),
            ("validation", "execution", True),
            ("validation", "memory", True),
            ("execution", "memory", True),
            ("execution", "healing", True),
            ("healing", "memory", True),
            ("healing", "healing", True),
            ("memory", "__end__", False),
        }


class TestGraphWithGuard:

    async def test_guard_failure_ends_graph_with_no_writes(self, live_primary, monkeypatch):
        """Guard forced to fail while the DB is actually writable: nothing may run."""
        await _bootstrap(live_primary)
        table = f"guard_g_{uuid4().hex[:10]}"
        monkeypatch.setattr(guard_node_mod, "check_primary", AsyncMock(return_value=False))
        before = await _row_counts(table)

        visited: list[str] = []
        final: dict = {}
        async for update in compiled.astream(_state(table), stream_mode="updates"):
            visited.extend(update.keys())
        final = await compiled.ainvoke(_state(table))

        assert visited == ["connectivity_guard"]
        assert final["terminal_status"] == "DB_UNAVAILABLE"
        assert final["terminal_reason"].startswith("DB_UNAVAILABLE")
        assert final["db_reachable"] is False
        assert final["memory_written"] is False
        assert final["drift_report"] is None
        assert await _row_counts(table) == before
        assert all(per_table == 0 for _, per_table in before.values())
        async with live_primary.connection() as conn:  # inspector never bootstrapped it
            cur = await conn.execute(
                "SELECT 1 FROM information_schema.tables WHERE table_name = %s", (table,)
            )
            assert await cur.fetchone() is None

    async def test_inspector_and_memory_never_run_spy(self, live_primary, monkeypatch):
        calls = _install_spies(monkeypatch)
        monkeypatch.setattr(guard_node_mod, "check_primary", AsyncMock(return_value=False))
        graph = supervisor.build_graph().compile()

        final = await graph.ainvoke(_state(f"guard_s_{uuid4().hex[:10]}"))
        assert final["terminal_status"] == "DB_UNAVAILABLE"
        assert calls == []

    async def test_real_unreachable_primary_ends_db_unavailable(self, dead_primary, monkeypatch):
        """No patching of the guard: a closed-port primary pool → DB_UNAVAILABLE."""
        monkeypatch.setattr(settings, "guard_timeout_s", 0.5)
        visited: list[str] = []
        async for update in compiled.astream(_state("guard_dead_t"), stream_mode="updates"):
            visited.extend(update.keys())
            final_update = update
        assert visited == ["connectivity_guard"]
        assert final_update["connectivity_guard"]["terminal_status"] == "DB_UNAVAILABLE"

    async def test_guard_passing_keeps_normal_path(self, live_primary, monkeypatch):
        await _bootstrap(live_primary)
        table = f"guard_ok_{uuid4().hex[:10]}"
        monkeypatch.setattr(memory_node_mod, "embed",
                            AsyncMock(return_value=(MOCK_EMBED_VECTOR, "gemini")))
        calls = _install_spies(monkeypatch)
        graph = supervisor.build_graph().compile()
        try:
            visited: list[str] = []
            async for update in graph.astream(
                _state(table, {"note": "hi", "label": "x"}), stream_mode="updates",
            ):
                visited.extend(update.keys())
            assert visited == [
                "connectivity_guard", "inspector", "ddl", "validation", "execution", "memory",
            ]
            assert calls == ["inspector", "memory"]

            # Same path through the module-level compiled graph (guard is real).
            final = await compiled.ainvoke(_state(table, {"note": "again", "label": "y"}))
            assert final["db_reachable"] is True
            assert final["terminal_status"] == "SUCCESS"
            assert final["memory_written"] is True
        finally:
            await _cleanup_table(table)

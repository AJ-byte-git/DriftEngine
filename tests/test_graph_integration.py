"""
tests/test_graph_integration.py
────────────────────────────────
End-to-end integration tests — all 7 verification scenarios from README.md.

These tests invoke the full LangGraph supervisor graph against a real test DB.
LLM and embedding calls are stubbed: no provider key is needed and none is used.

Strategy:
- A module-scoped fixture initialises the psycopg3 pool against TEST_POSTGRES_DSN and
  restores the previous one, so later modules never see it.
- All 7 graph nodes call get_connection() normally — no pool patching needed.
- Each test uses a unique table name to avoid cross-test interference.
- System tables are bootstrapped once.
- LLM functions are patched where they are used: ddl_node imports them by name.
"""

from __future__ import annotations

import asyncio
import os
from unittest.mock import AsyncMock
from uuid import uuid4

import psycopg
import pytest
import pytest_asyncio

from app.agent import llm_agent
from app.db import connection as db_connection
from app.db.metadata_tables import bootstrap_metadata_tables
from app.execution import verified_insert
from app.execution.query_runner import InsertExecutionError
from app.graph.nodes import ddl_node
from app.graph.supervisor import compiled
from app.queue.fcfs import reset_locks
from app.semantic import embeddings
from tests.conftest import MOCK_EMBED_VECTOR

TEST_DSN = os.getenv(
    "TEST_POSTGRES_DSN",
    "postgresql://etl_user:etl_pass@localhost:5433/etl_test",
)

# psycopg3 pool DSN uses plain postgresql:// (not postgresql+psycopg://)
_POOL_DSN = TEST_DSN.replace("postgresql+psycopg://", "postgresql://")


# ── Module-level pool & bootstrap ───────────────────────────────────────────

# The pool below is opened on the *session* event loop, so every test in this
# module must run on that same loop (pytest-asyncio 0.24 `loop_scope`).  This
# replaces the old session-scoped `event_loop` fixture override in conftest.py.
_LOOP = "session"


@pytest_asyncio.fixture(scope="module", loop_scope=_LOOP, autouse=True)
async def _init_test_pool():
    """Initialise the app's connection pool against the test DB for this module."""
    import psycopg_pool  # noqa: PLC0415

    pool = psycopg_pool.AsyncConnectionPool(
        conninfo=_POOL_DSN,
        min_size=2,
        max_size=10,
        open=False,
    )
    await pool.open()

    # Inject into the app's connection module
    previous = db_connection.primary_pool
    db_connection.primary_pool = pool

    # Bootstrap all system tables once
    async with db_connection.get_connection() as conn:
        await bootstrap_metadata_tables(conn)

    try:
        yield
    finally:
        db_connection.primary_pool = previous
        await pool.close()


@pytest.fixture(autouse=True)
def llm(monkeypatch):
    """Stub the providers.  Returns the DDL-generating mocks by name."""
    async def nested(*, table_name, item, **_):
        return f"ALTER TABLE {table_name} ADD COLUMN {item.column_name} JSONB"

    async def conflict(*, table_name, item, **_):
        return f"ALTER TABLE {table_name} ALTER COLUMN {item.column_name} TYPE TEXT"

    mocks = {
        "generate_nested_ddl": AsyncMock(side_effect=nested),
        "generate_conflict_ddl": AsyncMock(side_effect=conflict),
    }
    for name, mock in mocks.items():
        monkeypatch.setattr(ddl_node, name, mock)
    monkeypatch.setattr(embeddings, "_embed_gemini", AsyncMock(return_value=MOCK_EMBED_VECTOR))
    return mocks


# ── Per-test cleanup helper ───────────────────────────────────────────────────

async def _drop(table_name: str) -> None:
    async with db_connection.get_connection() as conn:
        await conn.execute(f"DROP TABLE IF EXISTS {table_name} CASCADE")
        await conn.commit()


# Every target_table value this module feeds into the graph.  The cleanup fixture
# below deletes ONLY rows keyed by these names, so rows written by other test
# modules (e.g. test_memory_agent.py) are never touched.
_USED_TABLES: set[str] = set()


def _base_state(table: str, payload: dict) -> dict:
    _USED_TABLES.add(table)
    return {
        "payload": payload,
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


@pytest_asyncio.fixture(loop_scope=_LOOP, autouse=True)
async def _cleanup_committed_rows():
    """After each test, delete the committed rows that test's graph runs created.

    The integration tests run the real graph, whose nodes commit to the system
    tables.  Left behind, those rows break test_memory_agent.py (whose
    `LIMIT 1` reads pick them up) when the suite runs in alphabetical order.
    Rows are keyed by the target_table values in `_USED_TABLES` — nothing else
    is deleted and no table is truncated.
    """
    yield
    tables = sorted(_USED_TABLES)
    if not tables:
        return
    async with await psycopg.AsyncConnection.connect(_POOL_DSN, autocommit=True) as conn:
        await conn.execute(
            "DELETE FROM vector_drift_memory WHERE metadata->>'table' = ANY(%s)", (tables,)
        )
        await conn.execute(
            "DELETE FROM vector_semantic_graph "
            "WHERE source_table = ANY(%s) OR related_table = ANY(%s)", (tables, tables)
        )
        await conn.execute(
            "DELETE FROM schema_migration_log WHERE table_name = ANY(%s)", (tables,)
        )
        await conn.execute(
            "DELETE FROM dlq_ingestion_failures WHERE target_table = ANY(%s)", (tables,)
        )
        await conn.execute(
            "DELETE FROM column_presence_log WHERE table_name = ANY(%s)", (tables,)
        )


async def _col_type(table: str, col: str) -> str | None:
    async with db_connection.get_connection() as conn:
        cur = await conn.execute(
            "SELECT data_type FROM information_schema.columns "
            "WHERE table_schema='public' AND table_name=%s AND column_name=%s",
            (table, col),
        )
        row = await cur.fetchone()
        return row[0] if row else None


# ═══════════════════════════════════════════════════════════════════════════════
# Scenario 1 — Initial Table Bootstrapping
# ═══════════════════════════════════════════════════════════════════════════════

@pytest.mark.asyncio(loop_scope="session")
class TestScenario1InitialBootstrap:
    """
    Payload: { "order_id": 1001, "amount": 49.99, "customer_id": 42 }
    - Table bootstrapped, NEW_SCALAR for all keys.
    - Layer 1: order_id→BIGINT, amount→NUMERIC(18,4), customer_id→BIGINT.
    - Rule-based DDL, no LLM. INSERT succeeds. terminal_status SUCCESS.
    """

    async def test_table_bootstrapped_and_insert_succeeds(self):
        await _drop("int_orders_s1")
        payload = {"order_id": 1001, "amount": 49.99, "customer_id": 42}
        state = _base_state("int_orders_s1", payload)
        result = await compiled.ainvoke(state)
        assert result["terminal_status"] == "SUCCESS"
        assert result["memory_written"] is True

    async def test_no_llm_call_for_scalar_drift(self, llm):
        """Pure scalar drift must not call the LLM."""
        await _drop("int_orders_s1b")
        payload = {"order_id": 1002, "amount": 9.99}
        state = _base_state("int_orders_s1b", payload)

        result = await compiled.ainvoke(state)

        for mock in llm.values():
            mock.assert_not_awaited()
        assert result["terminal_status"] == "SUCCESS"


# ═══════════════════════════════════════════════════════════════════════════════
# Scenario 2 — Scalar Drift with Layer 1 Override
# ═══════════════════════════════════════════════════════════════════════════════

@pytest.mark.asyncio(loop_scope="session")
class TestScenario2ScalarDriftLayer1:
    """
    shipped_at → TIMESTAMPTZ via Layer 1 _at pattern.
    discount_code → TEXT (no Layer 1 match).
    No LLM call.
    """

    async def test_shipped_at_gets_timestamptz_column(self):
        await _drop("int_orders_s2")
        async with db_connection.get_connection() as conn:
            await conn.execute(
                "CREATE TABLE int_orders_s2 (id BIGSERIAL PRIMARY KEY, "
                "ingested_at TIMESTAMPTZ DEFAULT NOW(), order_id BIGINT)"
            )
            await conn.commit()

        payload = {"order_id": 1002, "discount_code": "SUMMER10",
                   "shipped_at": "2026-09-17T10:00:00Z"}
        state = _base_state("int_orders_s2", payload)
        result = await compiled.ainvoke(state)
        assert result["terminal_status"] == "SUCCESS"

        col_type = await _col_type("int_orders_s2", "shipped_at")
        assert col_type is not None
        assert "timestamp" in col_type.lower()

    async def test_discount_code_gets_text_column(self):
        await _drop("int_orders_s2b")
        async with db_connection.get_connection() as conn:
            await conn.execute(
                "CREATE TABLE int_orders_s2b (id BIGSERIAL PRIMARY KEY, "
                "ingested_at TIMESTAMPTZ DEFAULT NOW())"
            )
            await conn.commit()

        state = _base_state("int_orders_s2b", {"discount_code": "PROMO"})
        result = await compiled.ainvoke(state)
        assert result["terminal_status"] == "SUCCESS"

        col_type = await _col_type("int_orders_s2b", "discount_code")
        assert col_type == "text"


# ═══════════════════════════════════════════════════════════════════════════════
# Scenario 3 — Nested Object with LLM-Informed DDL
# ═══════════════════════════════════════════════════════════════════════════════

@pytest.mark.asyncio(loop_scope="session")
class TestScenario3NestedObject:
    """
    shipping_updates → NEW_NESTED → LLM → ADD COLUMN JSONB.
    llm_generated=True in schema_migration_log.
    """

    async def test_nested_column_added_as_jsonb(self, llm):
        await _drop("int_orders_s3")
        async with db_connection.get_connection() as conn:
            await conn.execute(
                "CREATE TABLE int_orders_s3 (id BIGSERIAL PRIMARY KEY, "
                "ingested_at TIMESTAMPTZ DEFAULT NOW(), order_id BIGINT)"
            )
            await conn.commit()

        payload = {
            "order_id": 1003,
            "shipping_updates": [{"status": "shipped", "ts": "2026-09-17T10:00:00Z"}],
        }
        state = _base_state("int_orders_s3", payload)
        result = await compiled.ainvoke(state)
        assert result["terminal_status"] == "SUCCESS"

        col_type = await _col_type("int_orders_s3", "shipping_updates")
        assert col_type == "jsonb"
        llm["generate_nested_ddl"].assert_awaited_once()     # the stub is really in the path

    async def test_llm_generated_flag_in_migration_log(self):
        await _drop("int_orders_s3b")
        async with db_connection.get_connection() as conn:
            await conn.execute(
                "CREATE TABLE int_orders_s3b (id BIGSERIAL PRIMARY KEY, "
                "ingested_at TIMESTAMPTZ DEFAULT NOW())"
            )
            await conn.commit()

        state = _base_state("int_orders_s3b", {"metadata": {"k": "v"}})
        result = await compiled.ainvoke(state)
        assert result["terminal_status"] == "SUCCESS"

        async with db_connection.get_connection() as conn:
            cur = await conn.execute(
                "SELECT llm_generated FROM schema_migration_log "
                "WHERE table_name='int_orders_s3b' LIMIT 1"
            )
            row = await cur.fetchone()
        assert row is not None
        assert row[0] is True


# ═══════════════════════════════════════════════════════════════════════════════
# Scenario 4 — Type Conflict with PENDING_REVIEW / DLQ
# ═══════════════════════════════════════════════════════════════════════════════

@pytest.mark.asyncio(loop_scope="session")
class TestScenario4TypeConflict:
    """
    amount column exists as NUMERIC(18,4); incoming value is TEXT → TYPE_CONFLICT.
    LLM proposes resolution. requires_human_review=True.
    """

    async def test_type_conflict_handled(self, llm):
        await _drop("int_orders_s4")
        async with db_connection.get_connection() as conn:
            await conn.execute(
                "CREATE TABLE int_orders_s4 (id BIGSERIAL PRIMARY KEY, "
                "ingested_at TIMESTAMPTZ DEFAULT NOW(), amount NUMERIC(18,4))"
            )
            await conn.commit()

        state = _base_state("int_orders_s4", {"amount": "pending"})
        result = await compiled.ainvoke(state)
        assert result["terminal_status"] == "DLQ"
        llm["generate_conflict_ddl"].assert_awaited_once()
        assert result["memory_written"] is True
        # Whatever the LLM proposed, nothing was executed.
        async with db_connection.get_connection() as conn:
            cur = await conn.execute(
                "SELECT column_name, data_type FROM information_schema.columns "
                "WHERE table_name = 'int_orders_s4' ORDER BY ordinal_position"
            )
            columns = await cur.fetchall()
        assert columns[2:] == [("amount", "numeric")]

    async def test_memory_written_on_type_conflict(self):
        await _drop("int_orders_s4b")
        async with db_connection.get_connection() as conn:
            await conn.execute(
                "CREATE TABLE int_orders_s4b (id BIGSERIAL PRIMARY KEY, "
                "ingested_at TIMESTAMPTZ DEFAULT NOW(), amount NUMERIC(18,4))"
            )
            await conn.commit()

        state = _base_state("int_orders_s4b", {"amount": "pending"})
        result = await compiled.ainvoke(state)
        assert result["memory_written"] is True

        # At least one pgvector record written
        async with db_connection.get_connection() as conn:
            cur = await conn.execute(
                "SELECT 1 FROM vector_drift_memory LIMIT 1"
            )
            row = await cur.fetchone()
        assert row is not None


# ═══════════════════════════════════════════════════════════════════════════════
# Scenario 5 — Self-Healing
# ═══════════════════════════════════════════════════════════════════════════════

@pytest.mark.asyncio(loop_scope="session")
class TestScenario5SelfHealing:
    """
    Simulate INSERT failure → HealingAgent retries → SUCCESS.
    """

    async def test_healing_attempted_on_insert_failure(self, monkeypatch):
        await _drop("int_orders_s5")
        async with db_connection.get_connection() as conn:
            await conn.execute(
                "CREATE TABLE int_orders_s5 (id BIGSERIAL PRIMARY KEY, "
                "ingested_at TIMESTAMPTZ DEFAULT NOW(), order_id BIGINT)"
            )
            await conn.commit()

        # Patched where it is used: verified_insert imports execute_insert by name.
        real, calls = verified_insert.execute_insert, []

        async def flaky_insert(stmt, conn):
            calls.append(stmt.sql)
            if len(calls) == 1:
                raise InsertExecutionError(
                    "Simulated failure",
                    pg_error_message="column does not exist",
                    pg_traceback="Traceback...",
                )
            return await real(stmt, conn)

        heal = AsyncMock(
            return_value="INSERT INTO int_orders_s5 (order_id) VALUES (%s) RETURNING id")
        monkeypatch.setattr(verified_insert, "execute_insert", flaky_insert)
        monkeypatch.setattr(llm_agent, "generate_self_heal_sql", heal)
        result = await compiled.ainvoke(_base_state("int_orders_s5", {"order_id": 999}))

        heal.assert_awaited_once()
        assert len(calls) == 2
        assert (result["terminal_status"], result["heal_attempts"]) == ("SUCCESS", 1)
        assert result["memory_written"] is True
        async with db_connection.get_connection() as conn:
            rows = await (await conn.execute("SELECT order_id FROM int_orders_s5")).fetchall()
        assert rows == [(999,)]


# ═══════════════════════════════════════════════════════════════════════════════
# Scenario 6 — Concurrent Drift, Same Table (FCFS)
# ═══════════════════════════════════════════════════════════════════════════════

@pytest.mark.asyncio(loop_scope="session")
class TestScenario6ConcurrentDrift:
    """
    Two sequential requests on the same table — second sees NO_DRIFT.
    """

    async def test_second_request_no_ddl_race(self):
        reset_locks()
        await _drop("int_orders_s6")
        async with db_connection.get_connection() as conn:
            await conn.execute(
                "CREATE TABLE int_orders_s6 (id BIGSERIAL PRIMARY KEY, "
                "ingested_at TIMESTAMPTZ DEFAULT NOW())"
            )
            await conn.commit()

        # First request adds 'score'
        r1 = await compiled.ainvoke(_base_state("int_orders_s6", {"score": 42}))
        assert r1["terminal_status"] == "SUCCESS"

        # Second request — 'score' exists → NO_DRIFT → direct INSERT
        r2 = await compiled.ainvoke(_base_state("int_orders_s6", {"score": 99}))
        assert r2["terminal_status"] == "SUCCESS"

        # Column added exactly once
        async with db_connection.get_connection() as conn:
            cur = await conn.execute(
                "SELECT COUNT(*) FROM information_schema.columns "
                "WHERE table_name='int_orders_s6' AND column_name='score'"
            )
            row = await cur.fetchone()
        assert row[0] == 1

    async def test_concurrent_requests_both_complete(self):
        reset_locks()
        await _drop("int_orders_s6c")
        async with db_connection.get_connection() as conn:
            await conn.execute(
                "CREATE TABLE int_orders_s6c (id BIGSERIAL PRIMARY KEY, "
                "ingested_at TIMESTAMPTZ DEFAULT NOW())"
            )
            await conn.commit()

        from app.queue.fcfs import table_lock  # noqa: PLC0415

        results = []

        async def run(payload):
            async with table_lock("int_orders_s6c"):
                r = await compiled.ainvoke(_base_state("int_orders_s6c", payload))
                results.append(r)

        await asyncio.gather(
            run({"tag": "first"}),
            run({"tag": "second"}),
        )
        assert len(results) == 2
        assert all(r["memory_written"] for r in results)


# ═══════════════════════════════════════════════════════════════════════════════
# Scenario 7 — Cross-Table Semantic Hint
# ═══════════════════════════════════════════════════════════════════════════════

@pytest.mark.asyncio(loop_scope="session")
class TestScenario7CrossTableSemanticHint:
    """
    customers table bootstrap — memory agent must run successfully.
    No FK constraint auto-added.
    """

    async def test_table_bootstrap_succeeds(self):
        await _drop("int_customers_s7")
        state = _base_state("int_customers_s7", {"customer_name": "Alice"})
        result = await compiled.ainvoke(state)
        assert result["terminal_status"] == "SUCCESS"
        assert result["memory_written"] is True

    async def test_no_fk_constraint_auto_added(self):
        await _drop("int_customers_s7b")
        state = _base_state("int_customers_s7b", {"name": "Bob"})
        result = await compiled.ainvoke(state)

        async with db_connection.get_connection() as conn:
            cur = await conn.execute(
                "SELECT COUNT(*) FROM information_schema.table_constraints "
                "WHERE constraint_type='FOREIGN KEY' AND table_name='int_customers_s7b'"
            )
            row = await cur.fetchone()
        assert row[0] == 0
        assert result["memory_written"] is True


# ═══════════════════════════════════════════════════════════════════════════════
# Cross-cutting — memory_written always True
# ═══════════════════════════════════════════════════════════════════════════════

@pytest.mark.asyncio(loop_scope="session")
class TestMemoryAlwaysRuns:

    async def test_memory_written_true_on_every_run(self):
        await _drop("int_mem_check")
        state = _base_state("int_mem_check", {"order_id": 1})
        result = await compiled.ainvoke(state)
        assert result["memory_written"] is True
        assert result["terminal_status"] in ("SUCCESS", "DLQ", "PENDING_REVIEW")

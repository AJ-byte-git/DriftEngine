"""
tests/test_dlq_paths.py
───────────────────────
Hotfix H1 — a DLQ row must never be silently lost.

Every path that ends in ``terminal_status="DLQ"`` must leave **exactly one**
``dlq_ingestion_failures`` row, and must not write to the user table.  The bug
this file guards: after an INSERT failed inside the healing path the
connection's transaction was aborted, ``write_dlq`` ran on that same
connection, failed with ``current transaction is aborted`` and only logged it,
so the run ended in DLQ with no row.

Real etl_test database on localhost:5433 (committed state, read back through a
separate connection), Redis DB 15 via the autouse conftest fixture.  No real
LLM or embedding call is made: the LLM functions are patched and
``_embed_gemini`` is faked.
"""

from __future__ import annotations

from unittest.mock import AsyncMock
from uuid import uuid4

import psycopg
import pytest

from app import cache
from app.agent import llm_agent
from app.config import settings
from app.graph import supervisor
from app.semantic import embeddings

from tests.conftest import MOCK_EMBED_VECTOR
from tests.test_connectivity_guard import (  # noqa: F401 — live_primary is a fixture
    _PLAIN_DSN,
    _bootstrap,
    _cleanup_table,
    _state,
    live_primary,
)


# ═══════════════════════════════════════════════════════════════════════════════
# Helpers / fixtures
# ═══════════════════════════════════════════════════════════════════════════════

@pytest.fixture
def fake_embeddings(monkeypatch):
    monkeypatch.setattr(embeddings, "_embed_gemini", AsyncMock(return_value=MOCK_EMBED_VECTOR))


@pytest.fixture
async def table(live_primary, fake_embeddings):
    await _bootstrap(live_primary)
    name = f"dlqp_{uuid4().hex[:10]}"
    try:
        yield name
    finally:
        await _cleanup_table(name)
        await cache.close_redis()


async def _fetch(sql: str, params: tuple = ()) -> list[tuple]:
    async with await psycopg.AsyncConnection.connect(_PLAIN_DSN, autocommit=True) as conn:
        cur = await conn.execute(sql, params)
        return await cur.fetchall()


async def _exec(sql: str) -> None:
    async with await psycopg.AsyncConnection.connect(_PLAIN_DSN, autocommit=True) as conn:
        await conn.execute(sql)


async def _dlq_rows(table: str) -> list[tuple]:
    """(failure_reason, retry_count, last_attempted_sql) per DLQ row of *table*."""
    return await _fetch(
        "SELECT failure_reason, retry_count, last_attempted_sql "
        "FROM dlq_ingestion_failures WHERE target_table = %s ORDER BY id", (table,),
    )


async def _user_rows(table: str) -> int:
    return (await _fetch(f"SELECT count(*) FROM {table}"))[0][0]


async def _make_conflict_table(table: str) -> None:
    await _exec(
        f"CREATE TABLE {table} (id BIGSERIAL PRIMARY KEY, "
        f"ingested_at TIMESTAMPTZ DEFAULT now(), amount BIGINT)"
    )


async def _make_checked_table(table: str) -> None:
    """No drift for a string in ``amount``, but the INSERT violates the CHECK."""
    await _exec(
        f"CREATE TABLE {table} (id BIGSERIAL PRIMARY KEY, "
        f"ingested_at TIMESTAMPTZ DEFAULT now(), amount TEXT CHECK (length(amount) < 3))"
    )


def _patch_heal_llm(monkeypatch, table: str) -> AsyncMock:
    """A self-heal INSERT that fails like the first one."""
    heal = AsyncMock(return_value=f"INSERT INTO {table} (amount) VALUES (%s) RETURNING id")
    monkeypatch.setattr(llm_agent, "generate_self_heal_sql", heal)
    return heal


# ═══════════════════════════════════════════════════════════════════════════════
# Reproduction — the DLQ row lost after a failed INSERT in the healing path
# ═══════════════════════════════════════════════════════════════════════════════

class TestLostDlqRowReproduction:

    async def test_exhaustion_leaves_exactly_one_dlq_row(self, table, monkeypatch):
        await _make_checked_table(table)
        heal = _patch_heal_llm(monkeypatch, table)

        final = await supervisor.compiled.ainvoke(_state(table, {"amount": "not-a-number"}))

        assert final["terminal_status"] == "DLQ"
        assert not final["terminal_reason"].startswith("DLQ_WRITE_FAILED")
        assert heal.await_count == settings.self_heal_max_retries
        # The payload must not be lost: exactly one row, written after the last attempt.
        dlq = await _dlq_rows(table)
        assert [(r[0], r[1]) for r in dlq] == [
            ("MAX_RETRIES_EXCEEDED", settings.self_heal_max_retries)
        ]
        assert await _user_rows(table) == 0


# ═══════════════════════════════════════════════════════════════════════════════
# Every DLQ path — exactly one row, and DLQ_WRITE_FAILED when the write fails
# ═══════════════════════════════════════════════════════════════════════════════
#
# path                                   connection / transaction state at write_dlq
# ─────────────────────────────────────  ────────────────────────────────────────────
# healing_exhausted  (run_healing_loop)  healing_node's conn; the last INSERT attempt
#                                        ran in a savepoint → transaction healthy
# llm_unavailable    (run_healing_loop)  healing_node's conn; only reads before
# bypass_23505 / bypass_allowlist        healing_node's conn; fresh, nothing run on it
#                    (bypass_to_dlq)
# pending_syntax / pending_allowlist     healing_node's conn; _maybe_dlq → _pending_dlq,
#                    (_maybe_dlq)        written after run_healing_loop, only reads before
# type_conflict      (execution_node), type_conflict_repeat / ddl_llm_unavailable /
# ddl_circuit_open   (ddl_node)          dead_letter: its own fresh pool connection

SECRET = "secret-value-123"
MAX = settings.self_heal_max_retries


async def _healing_node_state(table: str, **overrides) -> dict:
    from app.execution.query_runner import InsertExecutionError  # noqa: PLC0415

    state = _state(table, {"amount": SECRET})
    state["execution_error"] = InsertExecutionError(
        message="INSERT execution failed",
        pg_error_message='invalid input syntax for type bigint: "x"',
        pg_traceback="tb",
        pg_error_code="22P02",
    )
    state.update(overrides)
    return state


async def _sc_healing_exhausted(table, monkeypatch):
    await _make_checked_table(table)
    _patch_heal_llm(monkeypatch, table)
    return await supervisor.compiled.ainvoke(_state(table, {"amount": SECRET}))


async def _sc_llm_unavailable(table, monkeypatch):
    from app.graph.nodes.healing_node import healing_node  # noqa: PLC0415

    await _make_conflict_table(table)
    monkeypatch.setattr(
        llm_agent, "generate_self_heal_sql",
        AsyncMock(side_effect=llm_agent.LLMUnavailableError("down")),
    )
    return await healing_node(await _healing_node_state(table, heal_attempts=MAX - 1))


async def _sc_bypass_23505(table, monkeypatch):
    from app.graph.nodes.healing_node import healing_node  # noqa: PLC0415

    await _make_conflict_table(table)
    state = await _healing_node_state(table)
    state["execution_error"].pg_error_code = "23505"
    return await healing_node(state)


async def _sc_bypass_allowlist(table, monkeypatch):
    from app.graph.nodes.healing_node import healing_node  # noqa: PLC0415
    from app.validation.syntax import ValidationResult  # noqa: PLC0415

    await _make_conflict_table(table)
    vr = ValidationResult(passed=False, failure_reason="blocked", failure_stage="ALLOWLIST")
    return await healing_node(await _healing_node_state(table, validation_result=vr))


async def _sc_pending_syntax(table, monkeypatch):
    from app.graph.nodes.healing_node import healing_node  # noqa: PLC0415

    await _make_conflict_table(table)
    monkeypatch.setattr(llm_agent, "generate_self_heal_sql", AsyncMock(return_value="NOT SQL ((("))
    return await healing_node(await _healing_node_state(table, heal_attempts=MAX - 1))


async def _sc_pending_allowlist(table, monkeypatch):
    from app.graph.nodes.healing_node import healing_node  # noqa: PLC0415

    await _make_conflict_table(table)
    monkeypatch.setattr(
        llm_agent, "generate_self_heal_sql", AsyncMock(return_value=f"DROP TABLE {table}"),
    )
    return await healing_node(await _healing_node_state(table, heal_attempts=MAX - 1))


async def _sc_type_conflict(table, monkeypatch):
    await _make_conflict_table(table)
    monkeypatch.setattr(llm_agent, "_call_groq", AsyncMock(
        return_value=f"```sql\nALTER TABLE {table} ADD COLUMN amount_shadow TEXT\n```"))
    return await supervisor.compiled.ainvoke(_state(table, {"amount": SECRET}))


async def _sc_type_conflict_repeat(table, monkeypatch):
    await _make_conflict_table(table)
    await _exec(
        "INSERT INTO schema_migration_log (table_name, column_name, ddl_statement, "
        f"drift_type, status) VALUES ('{table}', 'amount', 'x', 'LLM_GENERATED', "
        "'PENDING_REVIEW')")
    no_llm = AsyncMock(side_effect=AssertionError("no LLM call"))
    monkeypatch.setattr(llm_agent, "_call_groq", no_llm)
    monkeypatch.setattr(llm_agent, "_call_gemini", no_llm)
    return await supervisor.compiled.ainvoke(_state(table, {"amount": SECRET}))


async def _sc_ddl_llm_unavailable(table, monkeypatch):
    await _make_conflict_table(table)
    monkeypatch.setattr(llm_agent, "_call_groq", AsyncMock(side_effect=RuntimeError("g down")))
    monkeypatch.setattr(llm_agent, "_call_gemini", AsyncMock(side_effect=RuntimeError("m down")))
    return await supervisor.compiled.ainvoke(_state(table, {"amount": SECRET, "meta": {"a": 1}}))


async def _sc_ddl_circuit_open(table, monkeypatch):
    from tests.test_resilience import _force_open  # noqa: PLC0415

    await _make_conflict_table(table)
    await _force_open("groq")
    await _force_open("gemini_llm")
    return await supervisor.compiled.ainvoke(_state(table, {"amount": SECRET, "meta": {"a": 1}}))


# name → (scenario, expected failure_reason, expected retry_count, terminal_reason prefix)
PATHS = {
    "healing_exhausted":   (_sc_healing_exhausted,   "MAX_RETRIES_EXCEEDED", MAX, "Max retries"),
    "llm_unavailable":     (_sc_llm_unavailable,     "MAX_RETRIES_EXCEEDED", MAX, "LLM unavailable after"),
    "bypass_23505":        (_sc_bypass_23505,        "CONSTRAINT_VIOLATION", 0,   "DLQ bypass: CONSTRAINT_VIOLATION"),
    "bypass_allowlist":    (_sc_bypass_allowlist,    "VALIDATION_REJECTED",  0,   "DLQ bypass: VALIDATION_REJECTED"),
    "pending_syntax":      (_sc_pending_syntax,      "MAX_RETRIES_EXCEEDED", MAX, "Max retries"),
    "pending_allowlist":   (_sc_pending_allowlist,   "MAX_RETRIES_EXCEEDED", MAX, "Max retries"),
    "type_conflict":       (_sc_type_conflict,       "TYPE_CONFLICT",        0,   "TYPE_CONFLICT: amount is bigint"),
    "type_conflict_repeat": (_sc_type_conflict_repeat, "TYPE_CONFLICT",      0,   "TYPE_CONFLICT: amount is bigint"),
    "ddl_llm_unavailable": (_sc_ddl_llm_unavailable, "LLM_UNAVAILABLE",      0,   "LLM unavailable for"),
    "ddl_circuit_open":    (_sc_ddl_circuit_open,    "LLM_CIRCUIT_OPEN",     0,   "LLM_CIRCUIT_OPEN"),
}


class TestEveryDlqPath:

    @pytest.mark.parametrize("path", PATHS)
    async def test_exactly_one_row_and_no_user_row(self, path, table, monkeypatch, caplog):
        scenario, reason, retries, prefix = PATHS[path]
        caplog.set_level("DEBUG")

        final = await scenario(table, monkeypatch)

        assert final["terminal_status"] == "DLQ"
        assert final["terminal_reason"].startswith(prefix)
        dlq = await _dlq_rows(table)
        assert [(r[0], r[1]) for r in dlq] == [(reason, retries)]
        assert await _user_rows(table) == 0
        assert not [r for r in caplog.records if r.levelname == "CRITICAL"]
        assert "current transaction is aborted" not in caplog.text

    @pytest.mark.parametrize("path", PATHS)
    async def test_failed_dlq_write_is_critical_and_visible(
        self, path, table, monkeypatch, caplog,
    ):
        """write_dlq cannot write → no row, but: CRITICAL (table, reason, payload hash,
        never the payload values), terminal_status stays DLQ, terminal_reason says so."""
        from app.healing import loop  # noqa: PLC0415

        scenario, reason, _retries, prefix = PATHS[path]
        monkeypatch.setattr(loop, "_DLQ_INSERT_SQL", "INSERT INTO no_such_dlq_table VALUES (%s)")
        caplog.set_level("DEBUG")

        final = await scenario(table, monkeypatch)

        assert final["terminal_status"] == "DLQ"
        assert final["terminal_reason"].startswith("DLQ_WRITE_FAILED: " + prefix)
        assert await _dlq_rows(table) == []
        assert await _user_rows(table) == 0
        critical = [r for r in caplog.records if r.levelname == "CRITICAL"]
        assert len(critical) == 1
        msg = critical[0].getMessage()
        assert table in msg and reason in msg
        assert "payload_sha256=" in msg and len(msg.split("payload_sha256=")[1].split()[0]) == 64
        assert SECRET not in msg


# ═══════════════════════════════════════════════════════════════════════════════
# write_dlq / execute_insert in isolation
# ═══════════════════════════════════════════════════════════════════════════════

def _dlq_args(table: str, **kw) -> dict:
    args = dict(
        target_table=table, payload={"amount": SECRET}, failure_reason="MAX_RETRIES_EXCEEDED",
        pg_error_message="e", pg_traceback=None, retry_count=1,
        last_attempted_sql=None, rag_context_used=[],
    )
    args.update(kw)
    return args


class TestWriteDlq:

    async def test_returns_true_and_writes_on_a_healthy_connection(self, table, live_primary):
        from app.db.connection import get_connection  # noqa: PLC0415
        from app.healing.loop import write_dlq  # noqa: PLC0415

        async with get_connection() as conn:
            assert await write_dlq(conn=conn, **_dlq_args(table)) is True
        assert len(await _dlq_rows(table)) == 1

    async def test_aborted_connection_falls_back_to_a_fresh_connection(self, table, live_primary):
        """A caller that left its transaction failed still gets the row recorded."""
        from psycopg.pq import TransactionStatus  # noqa: PLC0415

        from app.db.connection import get_connection  # noqa: PLC0415
        from app.healing.loop import write_dlq  # noqa: PLC0415

        async with get_connection() as conn:
            with pytest.raises(psycopg.Error):
                await conn.execute("SELECT 1/0")
            assert conn.info.transaction_status == TransactionStatus.INERROR
            assert await write_dlq(conn=conn, **_dlq_args(table)) is True
        assert len(await _dlq_rows(table)) == 1

    async def test_failure_returns_false_and_does_not_poison_the_connection(
        self, db_conn, monkeypatch, caplog,
    ):
        from app.healing import loop  # noqa: PLC0415

        monkeypatch.setattr(loop, "_DLQ_INSERT_SQL", "INSERT INTO no_such_dlq_table VALUES (%s)")
        assert await loop.write_dlq(conn=db_conn, **_dlq_args("t")) is False
        # The failed write ran in its own savepoint: the transaction is still usable.
        cur = await db_conn.execute("SELECT 1")
        assert (await cur.fetchone())[0] == 1
        assert [r.levelname for r in caplog.records].count("CRITICAL") == 1

    async def test_never_raises(self, caplog):
        from app.healing.loop import write_dlq  # noqa: PLC0415

        assert await write_dlq(conn=None, **_dlq_args("t")) is False  # type: ignore[arg-type]
        assert await write_dlq(  # unserialisable payload
            conn=None, **_dlq_args("t", payload={"x": object()}),  # type: ignore[arg-type]
        ) is False

    def test_reason_prefix_helper(self):
        from app.healing.loop import dlq_terminal_reason  # noqa: PLC0415

        assert dlq_terminal_reason("r", True) == "r"
        assert dlq_terminal_reason("r", False) == "DLQ_WRITE_FAILED: r"


class TestSavepointPerAttempt:

    async def test_failed_attempt_keeps_earlier_work_and_the_connection(self, db_conn):
        from app.execution.insert_builder import InsertStatement  # noqa: PLC0415
        from app.execution.query_runner import InsertExecutionError, execute_insert  # noqa: PLC0415

        await db_conn.execute("CREATE TABLE sp_t (id BIGSERIAL PRIMARY KEY, amount BIGINT)")
        await db_conn.execute("INSERT INTO sp_t (amount) VALUES (1)")          # earlier work
        with pytest.raises(InsertExecutionError) as exc:
            await execute_insert(
                InsertStatement(sql="INSERT INTO sp_t (amount) VALUES (%s) RETURNING id",
                                bound_values=["nope"]), db_conn,
            )
        assert exc.value.pg_error_code == "22P02"
        # earlier work survives, the connection is usable, the next attempt succeeds
        new_id = await execute_insert(
            InsertStatement(sql="INSERT INTO sp_t (amount) VALUES (%s) RETURNING id",
                            bound_values=[2]), db_conn,
        )
        cur = await db_conn.execute("SELECT amount FROM sp_t ORDER BY id")
        assert [r[0] for r in await cur.fetchall()] == [1, 2]
        assert new_id is not None


# ═══════════════════════════════════════════════════════════════════════════════
# Unchanged happy paths
# ═══════════════════════════════════════════════════════════════════════════════

class TestHappyPathsUnchanged:

    async def test_flat_payload_succeeds_with_no_dlq_row(self, table, caplog):
        await _exec(
            f"CREATE TABLE {table} (id BIGSERIAL PRIMARY KEY, "
            f"ingested_at TIMESTAMPTZ DEFAULT now(), amount BIGINT)"
        )
        final = await supervisor.compiled.ainvoke(_state(table, {"amount": 5}))
        assert final["terminal_status"] == "SUCCESS"
        assert await _user_rows(table) == 1
        assert await _dlq_rows(table) == []
        assert not [r for r in caplog.records if r.levelname == "CRITICAL"]

    async def test_successful_heal_commits_the_row_and_writes_no_dlq(
        self, table, monkeypatch,
    ):
        from app.graph.nodes.healing_node import healing_node  # noqa: PLC0415

        await _make_conflict_table(table)
        monkeypatch.setattr(
            llm_agent, "generate_self_heal_sql",
            AsyncMock(return_value=f"INSERT INTO {table} (amount) VALUES (%s) RETURNING id"),
        )
        state = await _healing_node_state(table)
        state["payload"] = {"amount": 7}
        final = await healing_node(state)
        assert final["terminal_status"] == "SUCCESS"
        assert (await _fetch(f"SELECT amount FROM {table}")) == [(7,)]
        assert await _dlq_rows(table) == []

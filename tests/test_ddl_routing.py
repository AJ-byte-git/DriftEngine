"""
tests/test_ddl_routing.py
─────────────────────────
Master decision 25 / F1: ``route_after_ddl`` — a DDL-level terminal outcome
(DLQ / PENDING_REVIEW) goes straight to memory; validation, execution and
healing never run, nothing is inserted into the user table, and exactly one
dlq_ingestion_failures row records the dead letter.

Runs the real graph against etl_test (localhost:5433) with circuit-breaker state
on Redis DB 15.  No real LLM or embedding API is called: the LLM breakers are
forced OPEN or the provider calls are patched, and ``_embed_gemini`` is patched.
"""

from __future__ import annotations

from unittest.mock import AsyncMock
from uuid import uuid4

import psycopg
import pytest

from app import cache
from app.agent import llm_agent
from app.graph import supervisor
from app.graph.supervisor import route_after_ddl
from app.semantic import embeddings

from tests.conftest import MOCK_EMBED_VECTOR
from tests.test_connectivity_guard import (  # noqa: F401 — live_primary is a fixture
    _PLAIN_DSN,
    _bootstrap,
    _cleanup_table,
    _state,
    live_primary,
)
from tests.test_resilience import _force_open


# ═══════════════════════════════════════════════════════════════════════════════
# Helpers
# ═══════════════════════════════════════════════════════════════════════════════

_SPIED = ("validation_node", "execution_node", "healing_node", "memory_node")


def _spied_graph(monkeypatch):
    """Build a graph whose validation/execution/healing/memory nodes log calls."""
    calls: list[str] = []
    for attr in _SPIED:
        real = getattr(supervisor, attr)

        def _make(real_fn, label):
            async def spy(state):
                calls.append(label)
                return await real_fn(state)
            return spy

        monkeypatch.setattr(supervisor, attr, _make(real, attr.removesuffix("_node")))
    return supervisor.build_graph().compile(), calls


async def _run(graph, state) -> tuple[list[str], dict]:
    visited: list[str] = []
    final: dict = dict(state)
    async for update in graph.astream(state, stream_mode="updates"):
        for node, delta in update.items():
            visited.append(node)
            final.update(delta or {})
    return visited, final


async def _fetch(sql: str, params: tuple = ()) -> list[tuple]:
    async with await psycopg.AsyncConnection.connect(_PLAIN_DSN, autocommit=True) as conn:
        cur = await conn.execute(sql, params)
        return await cur.fetchall()


async def _user_rows(table: str) -> int:
    return (await _fetch(f"SELECT count(*) FROM {table}"))[0][0]


async def _dlq_rows(table: str) -> list[tuple]:
    return await _fetch(
        "SELECT failure_reason, pg_error_message, retry_count FROM dlq_ingestion_failures "
        "WHERE target_table = %s", (table,),
    )


@pytest.fixture
def fake_embeddings(monkeypatch):
    monkeypatch.setattr(embeddings, "_embed_gemini", AsyncMock(return_value=MOCK_EMBED_VECTOR))


@pytest.fixture
async def table(live_primary):
    await _bootstrap(live_primary)
    name = f"ddlr_{uuid4().hex[:10]}"
    try:
        yield name
    finally:
        await _cleanup_table(name)
        await cache.close_redis()


# ═══════════════════════════════════════════════════════════════════════════════
# Router
# ═══════════════════════════════════════════════════════════════════════════════

class TestRouteAfterDDL:

    def test_every_terminal_status(self):
        assert route_after_ddl({"terminal_status": None}) == "validation"
        assert route_after_ddl({"terminal_status": "DLQ"}) == "memory"
        assert route_after_ddl({"terminal_status": "PENDING_REVIEW"}) == "memory"
        assert route_after_ddl({"terminal_status": "DB_UNAVAILABLE"}) == "memory"

    def test_success_is_unexpected_and_logged(self, caplog):
        assert route_after_ddl({"terminal_status": "SUCCESS"}) == "memory"
        assert any("unexpected terminal_status=SUCCESS" in r.getMessage() for r in caplog.records)


# ═══════════════════════════════════════════════════════════════════════════════
# Graph — DDL-level DLQ is terminal
# ═══════════════════════════════════════════════════════════════════════════════

class TestDDLDeadLetterIsTerminal:

    async def test_llm_circuit_open_nested_goes_straight_to_dlq(
        self, table, fake_embeddings, monkeypatch,
    ):
        await _force_open("groq")
        await _force_open("gemini_llm")
        groq = AsyncMock(side_effect=AssertionError("no Groq call"))
        gemini = AsyncMock(side_effect=AssertionError("no Gemini call"))
        monkeypatch.setattr(llm_agent, "_call_groq", groq)
        monkeypatch.setattr(llm_agent, "_call_gemini", gemini)
        graph, calls = _spied_graph(monkeypatch)

        visited, final = await _run(graph, _state(table, {"note": "x", "meta": {"a": 1}}))

        assert visited == ["connectivity_guard", "inspector", "semantic", "ddl", "memory"]
        assert calls == ["memory"]  # validation, execution, healing never ran
        assert final["terminal_status"] == "DLQ"
        assert final["terminal_reason"].startswith("LLM_CIRCUIT_OPEN")
        assert final["memory_written"] is True
        assert await _user_rows(table) == 0
        dlq = await _dlq_rows(table)
        assert len(dlq) == 1
        assert dlq[0][0] == "LLM_CIRCUIT_OPEN"
        assert dlq[0][1].startswith("LLM_CIRCUIT_OPEN")
        assert dlq[0][2] == 0
        groq.assert_not_awaited()
        gemini.assert_not_awaited()

    async def test_llm_unavailable_nested_goes_straight_to_dlq(
        self, table, fake_embeddings, monkeypatch,
    ):
        monkeypatch.setattr(llm_agent, "_call_groq", AsyncMock(side_effect=RuntimeError("g down")))
        monkeypatch.setattr(llm_agent, "_call_gemini", AsyncMock(side_effect=RuntimeError("m down")))
        graph, calls = _spied_graph(monkeypatch)

        visited, final = await _run(graph, _state(table, {"note": "x", "meta": {"a": 1}}))

        assert visited == ["connectivity_guard", "inspector", "semantic", "ddl", "memory"]
        assert calls == ["memory"]
        assert final["terminal_status"] == "DLQ"
        assert final["terminal_reason"].startswith("LLM unavailable for meta")
        assert await _user_rows(table) == 0
        dlq = await _dlq_rows(table)
        assert [row[0] for row in dlq] == ["LLM_UNAVAILABLE"]

    async def test_a_conflict_already_waiting_for_review_goes_straight_to_dlq(
        self, table, fake_embeddings, monkeypatch,
    ):
        async with await psycopg.AsyncConnection.connect(_PLAIN_DSN, autocommit=True) as conn:
            await conn.execute(
                f"CREATE TABLE {table} (id BIGSERIAL PRIMARY KEY, "
                f"ingested_at TIMESTAMPTZ DEFAULT now(), amount BIGINT)"
            )
            await conn.execute(
                "INSERT INTO schema_migration_log (table_name, column_name, ddl_statement, "
                "drift_type, status) VALUES (%s, 'amount', 'x', 'LLM_GENERATED', "
                "'PENDING_REVIEW')", (table,))
        groq = AsyncMock(side_effect=AssertionError("no LLM call"))
        monkeypatch.setattr(llm_agent, "_call_groq", groq)
        monkeypatch.setattr(llm_agent, "_call_gemini", groq)
        graph, calls = _spied_graph(monkeypatch)

        visited, final = await _run(graph, _state(table, {"amount": "not-a-number"}))

        assert visited == ["connectivity_guard", "inspector", "semantic", "ddl", "memory"]
        assert calls == ["memory"]
        assert final["terminal_status"] == "DLQ"
        assert final["terminal_reason"].startswith("TYPE_CONFLICT: amount is bigint, got TEXT")
        assert await _user_rows(table) == 0
        assert [row[0] for row in await _dlq_rows(table)] == ["TYPE_CONFLICT"]
        groq.assert_not_awaited()

    async def test_nested_happy_path_unchanged(self, table, fake_embeddings, monkeypatch):
        monkeypatch.setattr(
            llm_agent, "_call_groq",
            AsyncMock(return_value=f"```sql\nALTER TABLE {table} ADD COLUMN meta JSONB\n```"),
        )
        graph, calls = _spied_graph(monkeypatch)

        visited, final = await _run(graph, _state(table, {"note": "x", "meta": {"a": 1}}))

        assert visited == [
            "connectivity_guard", "inspector", "semantic", "ddl",
            "validation", "execution", "memory",
        ]
        assert calls == ["validation", "execution", "memory"]
        assert final["terminal_status"] == "SUCCESS"
        assert await _user_rows(table) == 1
        assert await _dlq_rows(table) == []
        col = await _fetch(
            "SELECT data_type FROM information_schema.columns "
            "WHERE table_name = %s AND column_name = 'meta'", (table,),
        )
        assert col == [("jsonb",)]

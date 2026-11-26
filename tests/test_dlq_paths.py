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


async def _has_column(table: str, col: str) -> bool:
    return bool(await _fetch(
        "SELECT 1 FROM information_schema.columns WHERE table_name=%s AND column_name=%s",
        (table, col),
    ))


async def _make_conflict_table(table: str) -> None:
    await _exec(
        f"CREATE TABLE {table} (id BIGSERIAL PRIMARY KEY, "
        f"ingested_at TIMESTAMPTZ DEFAULT now(), amount BIGINT)"
    )


def _patch_type_conflict_llm(monkeypatch, table: str) -> AsyncMock:
    """Shadow-column DDL from the DDL agent; a self-heal INSERT that still cannot
    bind the string to the BIGINT column.  Returns the self-heal mock."""
    monkeypatch.setattr(
        llm_agent, "_call_groq",
        AsyncMock(return_value=f"```sql\nALTER TABLE {table} ADD COLUMN amount_shadow TEXT\n```"),
    )
    heal = AsyncMock(return_value=f"INSERT INTO {table} (amount) VALUES (%s) RETURNING id")
    monkeypatch.setattr(llm_agent, "generate_self_heal_sql", heal)
    return heal


# ═══════════════════════════════════════════════════════════════════════════════
# Reproduction — the DLQ row lost after a failed INSERT in the healing path
# ═══════════════════════════════════════════════════════════════════════════════

class TestLostDlqRowReproduction:

    async def test_type_conflict_exhaustion_leaves_exactly_one_dlq_row(
        self, table, monkeypatch,
    ):
        await _make_conflict_table(table)
        heal = _patch_type_conflict_llm(monkeypatch, table)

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
        # The shadow-column DDL committed earlier in the run is still there.
        assert await _has_column(table, "amount_shadow")

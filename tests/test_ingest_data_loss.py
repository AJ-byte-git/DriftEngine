"""
tests/test_ingest_data_loss.py
──────────────────────────────
Payload values that used to disappear while the job reported SUCCESS (session B6).

  - keys ``id`` / ``ingested_at`` were left out of the INSERT               → 422
  - a reserved word as a key stored nothing, as a table name gave a 500     → 422
  - a healed INSERT could rename, omit or replace a column                  → failed attempt

Postgres: etl_test (localhost:5433).  Redis: DB 15 on localhost:6380.
"""

from __future__ import annotations

from unittest.mock import AsyncMock
from uuid import uuid4

import pytest

from app.agent import llm_agent
from app.cache import get_redis
from app.config import settings
from app.db.identifiers import RESERVED_WORDS
from app.execution.insert_builder import InsertStatement, bind_value
from app.execution.query_runner import InsertExecutionError
from app.graph.nodes import ddl_node as ddl_node_mod
from app.execution.verified_insert import execute_verified_insert
from app.ingestion import schema_normalizer
from app.ingestion.errors import PayloadValidationError
from app.ingestion.models import NormalizedPayload

from tests.test_connectivity_guard import live_primary  # noqa: F401 — fixture
from tests.test_ingest_hardening import ROUTES, _exists, _query
from tests.test_ingest_route import (  # noqa: F401 — fixtures
    _assert_detail_only,
    client,
    fake_embeddings,
    spy,
    table,
    workers,
)


async def _assert_rejected(client, spy, route: str, table: str, payload: dict) -> str:
    """422, nothing queued, nothing run.  Returns the detail."""
    r = await client.post(route, json={"table": table, "payload": payload})
    detail = _assert_detail_only(r, 422)["detail"]
    assert spy.calls == 0
    assert await get_redis().keys("job:*") == []
    return detail


# ═══════════════════════════════════════════════════════════════════════════════
# 1 — columns DriftEngine fills itself
# ═══════════════════════════════════════════════════════════════════════════════

class TestManagedColumnKeys:

    @ROUTES
    @pytest.mark.parametrize("key", ["id", "ID", "Id", "ingested_at", "INGESTED_AT"])
    async def test_rejected_by_name(self, table, client, spy, route, key):
        detail = await _assert_rejected(client, spy, route, table, {"note": "x", key: 999})
        assert repr(key) in detail
        assert not await _exists(table)

    async def test_rejected_even_when_null(self, table, client, spy):
        await _assert_rejected(client, spy, "/ingest", table, {"note": "x", "id": None})

    async def test_names_that_only_contain_them_are_stored(self, table, client, monkeypatch):
        monkeypatch.setattr(ddl_node_mod, "generate_nested_ddl",
                            AsyncMock(return_value=f"ALTER TABLE {table} ADD COLUMN meta JSONB"))
        payload = {"order_id": 7, "identity": "a", "ingested_at_source": "b", "meta": {"id": 1}}
        r = await client.post("/ingest/sync", json={"table": table, "payload": payload})
        assert r.json()["terminal_status"] == "SUCCESS", r.json()["terminal_reason"]
        assert await _query(
            f"SELECT order_id, identity, ingested_at_source, meta->>'id' FROM {table}"
        ) == [(7, "a", "b", "1")]


# ═══════════════════════════════════════════════════════════════════════════════
# 2 — reserved words
# ═══════════════════════════════════════════════════════════════════════════════

def _normalize(table: str, payload: dict) -> NormalizedPayload:
    return schema_normalizer.validate(
        NormalizedPayload(source_id="default", target_table=table, payload=payload))


class TestReservedWords:

    @ROUTES
    @pytest.mark.parametrize("key", ["order", "User", "SELECT", "left"])
    async def test_key_is_422_and_named(self, table, client, spy, route, key):
        detail = await _assert_rejected(client, spy, route, table, {"note": "x", key: "y"})
        assert repr(key) in detail and "reserved word" in detail
        assert not await _exists(table)

    @ROUTES
    @pytest.mark.parametrize("name", ["order", "User", "left"])
    async def test_table_is_422_not_500(self, client, spy, route, name):
        detail = await _assert_rejected(client, spy, route, name, {"note": "x"})
        assert repr(name) in detail and "reserved word" in detail

    async def test_list_is_exactly_what_postgres_refuses(self):
        """The server's own catalogue, so a PostgreSQL upgrade that adds a word is noticed."""
        rows = await _query("SELECT word FROM pg_get_keywords() WHERE catcode IN ('R', 'T')")
        assert RESERVED_WORDS == {word for (word,) in rows}

    async def test_every_word_is_refused_by_postgres_and_by_the_gateway(self):
        import psycopg  # noqa: PLC0415

        from tests.test_connectivity_guard import _PLAIN_DSN  # noqa: PLC0415

        async with await psycopg.AsyncConnection.connect(_PLAIN_DSN, autocommit=True) as conn:
            for word in sorted(RESERVED_WORDS):
                # A syntax error, except "(like text)", which reads as a LIKE clause.
                with pytest.raises((psycopg.errors.SyntaxError, psycopg.errors.UndefinedTable)):
                    async with conn.transaction(force_rollback=True):
                        await conn.execute(f"CREATE TEMP TABLE t (id int, {word} text)")
                for table_name, payload in ((word, {"a": 1}), ("t", {word: 1})):
                    with pytest.raises(PayloadValidationError):
                        _normalize(table_name, payload)

    async def test_non_reserved_keywords_work_end_to_end(self, table, client):
        # "unreserved" and "column name" keywords: usable, so they must not be rejected.
        payload = {"name": "a", "value": "b", "position": 1, "timestamp": "c", "users": "d"}
        r = await client.post("/ingest/sync", json={"table": table, "payload": payload})
        assert r.json()["terminal_status"] == "SUCCESS", r.json()["terminal_reason"]
        assert await _query(
            f"SELECT name, value, position, timestamp, users FROM {table}"
        ) == [("a", "b", 1, "c", "d")]


# ═══════════════════════════════════════════════════════════════════════════════
# 3 — a healed INSERT must carry every value into its own column
# ═══════════════════════════════════════════════════════════════════════════════

# ``must`` is sent as null, so the first INSERT binds NULL to it and fails (23502).
# The right rewrite leaves it out; its default then applies.
_PAYLOAD = {
    "amount": 2000, "note": "hello", "meta": {"a": [1, True]},
    "seen_at": "2026-01-02T03:04:05+05:30", "must": None,
}
_GOOD_COLUMNS = "amount, note, meta, seen_at"


async def _make_healing_table(name: str) -> None:
    await _query(
        f"CREATE TABLE {name} (id BIGSERIAL PRIMARY KEY, "
        "ingested_at TIMESTAMPTZ DEFAULT now(), amount BIGINT, amount_text TEXT, "
        "note TEXT, meta JSONB, seen_at TIMESTAMPTZ, must TEXT NOT NULL DEFAULT 'd')")


async def _heal(client, monkeypatch, table: str, rewrite: str, payload: dict = _PAYLOAD):
    """Post *payload*; every healing attempt answers *rewrite*.  (response, LLM mock)"""
    llm = AsyncMock(return_value=rewrite.format(t=table))
    monkeypatch.setattr(llm_agent, "generate_self_heal_sql", llm)
    r = await client.post("/ingest/sync", json={"table": table, "payload": payload})
    return r.json(), llm


async def _dlq(table: str) -> list[tuple]:
    return await _query(
        "SELECT failure_reason, retry_count, raw_payload FROM dlq_ingestion_failures "
        "WHERE target_table = %s", table)


class TestHealedInsertKeepsEveryValue:

    @pytest.mark.parametrize("rewrite", [
        # renames a column
        "INSERT INTO {t} (amount_text, note, meta, seen_at) VALUES (%s, %s, %s, %s) RETURNING id",
        # omits one
        "INSERT INTO {t} (amount, note, meta) VALUES (%s, %s, %s) RETURNING id",
        # replaces a value
        "INSERT INTO {t} (" + _GOOD_COLUMNS + ") VALUES (%s + 1, %s, %s, %s) RETURNING id",
        "INSERT INTO {t} (" + _GOOD_COLUMNS + ") VALUES (%s, upper(%s), %s, %s) RETURNING id",
        "INSERT INTO {t} (" + _GOOD_COLUMNS + ") VALUES (%s, %s || 'x', %s, %s) RETURNING id",
        # narrows it
        "INSERT INTO {t} (" + _GOOD_COLUMNS + ") "
        "VALUES (%s, %s::varchar(2), %s, %s) RETURNING id",
        "INSERT INTO {t} (" + _GOOD_COLUMNS + ") VALUES (%s, %s, %s, %s::date) RETURNING id",
        # moves a value to the neighbouring column (note's %s is the second one)
        "INSERT INTO {t} (amount_text, note, amount, meta, seen_at) "
        "VALUES (coalesce(%s, %s), 'x', %s, %s, %s) RETURNING id",
        # hides which row was written
        "INSERT INTO {t} (" + _GOOD_COLUMNS + ") VALUES (%s, %s, %s, %s) RETURNING 1",
        "INSERT INTO {t} (" + _GOOD_COLUMNS + ") VALUES (%s, %s, %s, %s)",
    ])
    async def test_lossy_rewrite_is_dead_lettered(self, table, client, monkeypatch, rewrite):
        await _make_healing_table(table)
        body, llm = await _heal(client, monkeypatch, table, rewrite)
        assert body["terminal_status"] == "DLQ", body["terminal_reason"]
        assert llm.await_count == settings.self_heal_max_retries
        assert await _query(f"SELECT count(*) FROM {table}") == [(0,)]
        assert await _dlq(table) == [
            ("MAX_RETRIES_EXCEEDED", settings.self_heal_max_retries, _PAYLOAD)]

    @pytest.mark.parametrize("values", [
        "%s, %s, %s, %s",
        "%s::bigint, %s::text, %s::jsonb, %s::timestamptz",
        "CAST(%s AS numeric), btrim(%s), %s, %s",
    ])
    async def test_a_legitimate_fix_still_succeeds(self, table, client, monkeypatch, values):
        await _make_healing_table(table)
        body, llm = await _heal(
            client, monkeypatch, table,
            "INSERT INTO {t} (" + _GOOD_COLUMNS + f") VALUES ({values}) RETURNING id")
        assert body["terminal_status"] == "SUCCESS", body["terminal_reason"]
        assert llm.await_count == 1
        assert await _query(
            f"SELECT amount, note, meta, seen_at = '2026-01-01T21:34:05Z', must FROM {table}"
        ) == [(2000, "hello", {"a": [1, True]}, True, "d")]
        assert await _dlq(table) == []

    async def test_a_later_attempt_can_succeed(self, table, client, monkeypatch):
        await _make_healing_table(table)
        good = (f"INSERT INTO {table} ({_GOOD_COLUMNS}) VALUES (%s, %s, %s, %s) "
                "RETURNING id")
        llm = AsyncMock(side_effect=[
            f"INSERT INTO {table} (note) VALUES (%s) RETURNING id", good])
        monkeypatch.setattr(llm_agent, "generate_self_heal_sql", llm)
        r = await client.post("/ingest/sync", json={"table": table, "payload": _PAYLOAD})
        assert r.json()["terminal_status"] == "SUCCESS", r.json()["terminal_reason"]
        assert await _query(f"SELECT amount, note FROM {table}") == [(2000, "hello")]

    async def test_type_conflict_value_is_not_dropped_for_a_shadow_column(
        self, table, client, monkeypatch,
    ):
        """It used to store NULL in the shadow column and report SUCCESS.  Now the column
        is only proposed, and healing is not reached."""
        await _query(f"CREATE TABLE {table} (id BIGSERIAL PRIMARY KEY, "
                     "ingested_at TIMESTAMPTZ DEFAULT now(), amount BIGINT)")
        monkeypatch.setattr(ddl_node_mod, "generate_conflict_ddl", AsyncMock(
            return_value=f"ALTER TABLE {table} ADD COLUMN amount_shadow TEXT"))
        body, heal = await _heal(
            client, monkeypatch, table,
            "INSERT INTO {t} (amount_shadow) VALUES (%s) RETURNING id", {"amount": "12 USD"})
        assert body["terminal_status"] == "DLQ", body["terminal_reason"]
        heal.assert_not_awaited()
        assert await _query(f"SELECT count(*) FROM {table}") == [(0,)]
        assert [r[2] for r in await _dlq(table)] == [{"amount": "12 USD"}]


@pytest.mark.parametrize("column_type,expression,value,kept", [
    ("bigint", "%s", "42", True),
    ("bigint", "%s::bigint", 1.7, False),
    ("integer", "%s", 1.7, False),
    ("numeric(18,4)", "%s", 19.99, True),
    ("numeric(18,4)", "%s", "19.990", True),
    ("numeric(18,4)", "%s", 1.23456, False),
    ("numeric(18,4)", "%s::numeric", "1.23456", False),
    ("numeric", "%s", 9007199254740993, True),
    ("double precision", "%s", 9007199254740993, False),
    ("double precision", "%s", 0.1, True),
    ("real", "%s", 0.123456789, False),
    ("text", "%s", 100.0, True),
    ("text", "%s", 42, True),
    ("text", "%s", True, True),
    ("text", "%s", {"a": [1.5, None]}, True),
    ("text", "%s::char", "hello", False),
    ("varchar(3)", "%s::text::varchar(3)", "hello", False),
    ("char(8)", "%s", "ab", True),
    ("boolean", "%s", "yes", True),
    ("boolean", "%s::boolean", "off", True),
    ("boolean", "NOT %s::boolean", "off", False),
    ("integer", "%s::boolean::integer", True, True),
    ("jsonb", "%s", {"a": 1.0, "b": [True]}, True),
    ("jsonb", "%s::jsonb", '{"a": 1}', True),
    ("jsonb", "to_jsonb(%s::text)", "plain", True),
    ("jsonb", "replace(%s, 'true', '1')::jsonb", {"a": True}, False),
    ("timestamptz", "%s", "2026-01-02T03:04:05.123456Z", True),
    ("timestamptz", "%s::date", "2026-01-02T03:04:05Z", False),
    ("timestamptz", "to_timestamp(%s)", 1767323045, True),
    ("timestamp", "%s", "2026-01-02T03:04:05Z", True),
    ("timestamp", "%s", "2026-01-02T03:04:05+05:30", False),
    ("date", "%s", "2026-01-02", True),
    ("date", "%s", "2026-01-02T03:04:05Z", False),
    ("time", "%s", "03:04:05", True),
    ("uuid", "%s::uuid", "6F9619FF-8B86-D011-B42D-00C04FC964FF", True),
    ("text", "coalesce(%s, 'x')", "", True),
    ("text", "nullif(%s, '')", "", False),
    ("text", "DEFAULT", "lost", False),
])
async def test_read_back_compares_real_column_types(db_conn, column_type, expression, value, kept):
    name = f"rb_{uuid4().hex[:10]}"
    await db_conn.execute(f"CREATE TABLE {name} (id BIGSERIAL PRIMARY KEY, v {column_type})")
    params = [bind_value(value)] if "%s" in expression else []
    stmt = InsertStatement(f"INSERT INTO {name} (v) VALUES ({expression}) RETURNING id", params)
    if kept:
        await execute_verified_insert(stmt, name, {"v": value}, db_conn)
    else:
        with pytest.raises(InsertExecutionError):
            await execute_verified_insert(stmt, name, {"v": value}, db_conn)
    cur = await db_conn.execute(f"SELECT count(*) FROM {name}")     # rolled back unless kept
    assert await cur.fetchone() == (1 if kept else 0,)

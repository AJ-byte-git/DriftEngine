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

import pytest

from app.cache import get_redis
from app.db.identifiers import RESERVED_WORDS
from app.graph.nodes import ddl_node as ddl_node_mod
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

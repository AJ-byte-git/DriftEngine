"""
tests/test_exact_values.py
──────────────────────────
A job must never report SUCCESS, and a schema change must never destroy data, when a value
was not kept exactly (session B6 follow-up).

  1. a column name chose a type that could not hold the value     → the value's type
  2. only a healed INSERT was read back                           → the first one too

Postgres: etl_test (localhost:5433).  Redis: DB 15 on localhost:6380.
"""

from __future__ import annotations

from datetime import datetime, timezone
from decimal import Decimal
from unittest.mock import AsyncMock

import pytest

from app.agent import llm_agent
from app.execution.insert_builder import build_insert
from app.execution.verified_insert import ValueNotKeptError, execute_verified_insert
from app.graph.nodes import ddl_node as ddl_node_mod
from app.inspector.catalog import ColumnDefinition
from app.inspector.drift import DriftType, classify_drift
from app.semantic.naming_conventions import apply_layer1

from tests.test_connectivity_guard import live_primary  # noqa: F401 — fixture
from tests.test_ingest_hardening import _query
from tests.test_ingest_route import (  # noqa: F401 — fixtures
    client,
    fake_embeddings,
    table,
    workers,
)


async def _send(client, table: str, payload: dict) -> dict:
    r = await client.post("/ingest/sync", json={"table": table, "payload": payload})
    assert r.status_code == 200, r.text
    return r.json()


async def _types(table: str) -> dict[str, str]:
    """Column → type as PostgreSQL prints it, without id and ingested_at."""
    rows = await _query(
        "SELECT attname, format_type(atttypid, atttypmod) FROM pg_attribute "
        "WHERE attrelid = %s::regclass AND attnum > 0 AND NOT attisdropped", table)
    return {k: v for k, v in rows if k not in ("id", "ingested_at")}


@pytest.fixture
def no_heal(monkeypatch) -> AsyncMock:
    """The healing LLM: counts calls and is unavailable."""
    mock = AsyncMock(side_effect=llm_agent.LLMUnavailableError("stub"))
    monkeypatch.setattr(llm_agent, "generate_self_heal_sql", mock)
    return mock


# ═══════════════════════════════════════════════════════════════════════════════
# 1 — a name suggests a type; the value decides
# ═══════════════════════════════════════════════════════════════════════════════

@pytest.mark.parametrize("name,value,expected", [
    # the rule's type holds the value
    ("item_count", 3, "BIGINT"),
    ("user_id", 7, "BIGINT"),
    ("is_active", False, "BOOLEAN"),
    ("late_fee", 4999.99, "NUMERIC(18,4)"),
    ("late_fee", 12, "NUMERIC(18,4)"),
    ("created_at", "2026-01-02T03:04:05Z", "TIMESTAMPTZ"),
    ("created_at", "2026-01-02 03:04:05.123456+05:30", "TIMESTAMPTZ"),
    ("created_at", "2026-01-02T03:04:05z", "TIMESTAMPTZ"),
    ("start_time", "2026-01-02T03:04:05", "TIMESTAMPTZ"),
    ("birth_date", "1990-05-17", "TIMESTAMPTZ"),
    ("tag_json", {"a": 1}, "JSONB"),
    ("event_log", [1], "JSONB"),
    ("session_id", "sess_8f3k", "TEXT"),
    ("zip_code", 94105, "TEXT"),
    # it does not: fall back to the type of the value
    ("line_total", 49.99, None),
    ("item_qty", 2.5, None),
    ("item_quantity", 2.0, None),
    ("order_count", "007", None),
    ("order_count", True, None),
    ("order_count", 2**63, None),
    ("user_id", 1.5, None),
    ("user_id", True, None),
    ("unit_price", 1.2345678, None),
    ("unit_price", 10**14, None),
    ("unit_price", float("nan"), None),
    ("unit_price", "19.99", None),
    ("is_active", "yes", None),
    ("has_items", 3, None),
    ("was_price", 19.99, None),
    ("created_at", "now", None),
    ("created_at", "today", None),
    ("created_at", "2026-13-01", None),
    ("created_at", "2026-01-02T03:04:05.1234561Z", None),
    ("created_at", 1767323045, None),
    ("response_time", 1.5, None),
    ("start_time", "14:30:00", None),
    ("config_json", "plain text", None),
    ("config_json", '{"a": 1, "a": 2}', None),
    ("user_meta", 5, None),
])
def test_a_name_rule_applies_only_if_its_type_holds_the_value(name, value, expected):
    kind = DriftType.NEW_NESTED if isinstance(value, (dict, list)) else DriftType.NEW_SCALAR
    assert apply_layer1(name, kind, value) == expected


@pytest.mark.parametrize("existing,expected", [
    (None, "TEXT"), ("text", "TEXT"), ("timestamp with time zone", "TIMESTAMPTZ")])
def test_a_sub_microsecond_timestamp_is_text_where_the_type_is_open(existing, expected):
    column = existing and ColumnDefinition("seen", existing, 3, "YES", "x")
    item = classify_drift("seen", "2026-01-02T03:04:05.123456789Z", column)
    assert item.inferred_pg_type == expected


class TestNameRulesEndToEnd:

    async def test_values_are_stored_exactly(self, table, client, no_heal):
        payload = {"line_total": 49.99, "item_qty": 2.5, "unit_price": 1.2345678,
                   "created_at": "now", "response_time": 1.5, "has_items": 3,
                   "config_json": "plain text", "start_time": "14:30:00"}
        body = await _send(client, table, payload)
        assert body["terminal_status"] == "SUCCESS", body["terminal_reason"]
        assert await _types(table) == {
            "line_total": "double precision", "item_qty": "double precision",
            "unit_price": "double precision", "created_at": "text",
            "response_time": "double precision", "has_items": "bigint",
            "config_json": "text", "start_time": "text",
        }
        assert await _query(
            f"SELECT {', '.join(payload)} FROM {table}") == [tuple(payload.values())]
        no_heal.assert_not_awaited()

    async def test_a_fitting_value_still_gets_the_rule_type(self, table, client, no_heal):
        body = await _send(client, table, {
            "line_total": 50, "mrr_amount": 4999.99, "created_at": "2026-01-02T03:04:05Z"})
        assert body["terminal_status"] == "SUCCESS", body["terminal_reason"]
        assert await _types(table) == {
            "line_total": "bigint", "mrr_amount": "numeric(18,4)",
            "created_at": "timestamp with time zone"}
        assert await _query(f"SELECT * FROM {table}") and await _query(
            f"SELECT line_total, mrr_amount, created_at FROM {table}"
        ) == [(50, Decimal("4999.9900"), datetime(2026, 1, 2, 3, 4, 5, tzinfo=timezone.utc))]

    async def test_the_semantic_path_passes_the_values_too(
        self, table, client, monkeypatch, no_heal,
    ):
        """A nested field sends the job through the semantic node."""
        monkeypatch.setattr(ddl_node_mod, "generate_nested_ddl", AsyncMock(
            return_value=f"ALTER TABLE {table} ADD COLUMN extra JSONB"))
        body = await _send(client, table, {
            "session_id": "sess_8f3k", "line_total": 49.99, "extra": {"a": 1}})
        assert body["terminal_status"] == "SUCCESS", body["terminal_reason"]
        assert body["trace_semantic"]["layer1_overrides"] == {"session_id": "TEXT"}
        assert await _query(f"SELECT session_id, line_total FROM {table}") == [
            ("sess_8f3k", 49.99)]

    async def test_a_cached_type_is_not_reused_for_a_value_it_cannot_hold(
        self, table, client, no_heal,
    ):
        """Same drift fingerprint (new DOUBLE PRECISION column), different value."""
        await _send(client, table, {"unit_price": 1.5})
        assert await _types(table) == {"unit_price": "numeric(18,4)"}
        await _query(f"ALTER TABLE {table} DROP COLUMN unit_price")
        body = await _send(client, table, {"unit_price": 1.2345678})
        assert body["terminal_status"] == "SUCCESS", body["terminal_reason"]
        assert await _types(table) == {"unit_price": "double precision"}
        assert await _query(f"SELECT unit_price FROM {table} ORDER BY id DESC LIMIT 1") == [
            (1.2345678,)]


# ═══════════════════════════════════════════════════════════════════════════════
# 2 — the first INSERT is read back
# ═══════════════════════════════════════════════════════════════════════════════

async def _existing(table: str, column_type: str) -> None:
    await _query(f"CREATE TABLE {table} (id BIGSERIAL PRIMARY KEY, "
                 f"ingested_at TIMESTAMPTZ DEFAULT now(), v {column_type})")


@pytest.fixture
def shadow(monkeypatch, table) -> None:
    """A string for a typed column is a TYPE_CONFLICT: the LLM adds a shadow column."""
    monkeypatch.setattr(ddl_node_mod, "generate_conflict_ddl", AsyncMock(
        return_value=f"ALTER TABLE {table} ADD COLUMN v_shadow TEXT"))


@pytest.mark.parametrize("column_type,value", [
    ("timestamptz", "2026-01-02T03:04:05Z"),
    ("timestamptz", "2026-01-02T03:04:05.123456+05:30"),
    ("timestamptz", "2026-01-02T03:04:05z"),
    ("timestamptz", "2026-01-02 03:04:05"),
    ("timestamptz", "2026-01-02T03:04:05"),
    ("timestamptz", "2026-01-02"),
    ("timestamp", "2026-01-02T03:04:05"),
    ("timestamp", "2026-01-02T03:04:05Z"),
    ("date", "2026-01-02"),
    ("time", "03:04:05.5"),
    ("text", "2026-01-02T03:04:05+05:30"),
    ("bigint", "42"),
    ("integer", " 42 "),
    ("numeric(18,4)", "19.990"),
    ("numeric(18,4)", 19.99),
    ("numeric(18,4)", 1.2345678),           # the widening rule drops the typmod first
    ("numeric", 0.30000000000000004),
    ("numeric", "123456789012345678.123456789"),
    ("double precision", "0.1"),
    ("double precision", 1e300),
    ("boolean", True),
    ("boolean", "false"),
    ("text", False),
    ("jsonb", {"a": [1, {"b": None, "c": 1.5}], "d": True}),
    ("jsonb", [1, "two", 3.0]),
    ("jsonb", '{"a": 1}'),
    ("text", {"a": 1}),
    ("char(8)", "ab"),
    ("char(8)", "ab "),
    ("varchar(5)", "hello"),
    ("uuid", "6F9619FF-8B86-D011-B42D-00C04FC964FF"),
])
async def test_a_value_the_column_holds_succeeds(
    table, client, no_heal, shadow, column_type, value,
):
    await _existing(table, column_type)
    body = await _send(client, table, {"v": value})
    assert body["terminal_status"] == "SUCCESS", body["terminal_reason"]
    assert await _query(f"SELECT count(*) FROM {table} WHERE v IS NOT NULL") == [(1,)]
    no_heal.assert_not_awaited()


@pytest.mark.parametrize("column_type,value", [
    ("numeric(18,4)", "1.2345678"),
    ("numeric(10,0)", "1.5"),
    ("double precision", "9007199254740993"),
    ("timestamptz", "2026-01-02T03:04:05.1234561Z"),    # PostgreSQL and Python cut alike
    ("timestamptz", "now"),
    ("timestamp", "2026-01-02T03:04:05+05:30"),
    ("date", "2026-01-02T03:04:05Z"),
    ("jsonb", '{"a": 1, "a": 2}'),
    ("boolean", "of"),                                  # PostgreSQL reads it as off
])
async def test_a_value_the_column_cannot_hold_goes_to_the_dlq_without_healing(
    table, client, no_heal, shadow, column_type, value,
):
    await _existing(table, column_type)
    body = await _send(client, table, {"v": value})

    assert body["terminal_status"] == "DLQ", body["terminal_reason"]
    assert body["terminal_reason"].startswith("DLQ bypass: VALUE_NOT_KEPT")
    assert body["terminal_reason"].endswith("column(s) exactly: v")
    no_heal.assert_not_awaited()
    assert await _query(f"SELECT count(*) FROM {table}") == [(0,)]
    assert await _query(
        "SELECT failure_reason, retry_count, raw_payload, last_attempted_sql LIKE 'INSERT%%' "
        "FROM dlq_ingestion_failures WHERE target_table = %s", table,
    ) == [("VALUE_NOT_KEPT", 0, {"v": value}, True)]


async def test_a_payload_key_without_a_column_is_not_dropped(db_conn):
    await db_conn.execute("CREATE TABLE rb_missing (id BIGSERIAL PRIMARY KEY, a text)")
    payload = {"a": "x", "b": "lost"}
    stmt = await build_insert("rb_missing", payload, db_conn)
    with pytest.raises(ValueNotKeptError, match="exactly: b"):
        await execute_verified_insert(stmt, "rb_missing", payload, db_conn)
    cur = await db_conn.execute("SELECT count(*) FROM rb_missing")
    assert await cur.fetchone() == (0,)

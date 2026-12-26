"""
tests/test_exact_values.py
──────────────────────────
A job must never report SUCCESS, and a schema change must never destroy data, when a value
was not kept exactly (session B6 follow-up).

  1. a column name chose a type that could not hold the value     → the value's type

Postgres: etl_test (localhost:5433).  Redis: DB 15 on localhost:6380.
"""

from __future__ import annotations

from datetime import datetime, timezone
from decimal import Decimal
from unittest.mock import AsyncMock

import pytest

from app.agent import llm_agent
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

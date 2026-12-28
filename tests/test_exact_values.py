"""
tests/test_exact_values.py
──────────────────────────
A job must never report SUCCESS, and a schema change must never destroy data, when a value
was not kept exactly (session B6 follow-up).

  1. a column name chose a type that could not hold the value     → the value's type
  2. only a healed INSERT was read back                           → the first one too
     (the inspector now stops such a value first, test_type_conflicts.py)
  3. LLM DDL could narrow a column that has data                  → refused, never run
  4. of two equal keys in the JSON body the last one won          → 422
  5. a long decimal was rounded by the JSON parser                 → 422

Postgres: etl_test (localhost:5433).  Redis: DB 15 on localhost:6380.
"""

from __future__ import annotations

from datetime import datetime, timezone
from decimal import Decimal
from unittest.mock import AsyncMock

import psycopg
import pytest

from app.agent import llm_agent
from app.cache import get_redis
from app.config import settings
from app.agent.rule_engine import DDLProposal
from app.execution.ddl_runner import DDLExecutionError, run_ddl
from app.execution.insert_builder import build_insert
from app.execution.verified_insert import ValueNotKeptError, execute_verified_insert
from app.graph.nodes import ddl_node as ddl_node_mod
from app.ingestion import schema_normalizer
from app.ingestion.adapters.flat_json_adapter import FlatJsonAdapter
from app.ingestion.models import NormalizedPayload
from app.inspector.catalog import ColumnDefinition
from app.inspector import drift
from app.inspector.drift import DriftType, classify_drift
from app.semantic.naming_conventions import apply_layer1
from app.validation.type_change import lossy_type_change

from tests.test_connectivity_guard import _PLAIN_DSN, live_primary  # noqa: F401 — fixture
from tests.test_ingest_hardening import ROUTES, _exists, _query
from tests.test_ingest_route import (  # noqa: F401 — fixtures
    _assert_detail_only,
    client,
    fake_embeddings,
    spy,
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
    (None, "TEXT"), ("text", "TEXT"), ("timestamp with time zone", "TEXT")])
def test_a_sub_microsecond_timestamp_is_text(existing, expected):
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

    async def test_a_whole_number_can_follow_a_fraction(self, table, client, no_heal):
        """line_total 49.99 makes a double precision column; 50 is not a conflict."""
        for value in (49.99, 50, 51):
            body = await _send(client, table, {"line_total": value})
            assert body["terminal_status"] == "SUCCESS", body["terminal_reason"]
        assert await _types(table) == {"line_total": "double precision"}
        assert await _query(f"SELECT line_total FROM {table} ORDER BY id") == [
            (49.99,), (50.0,), (51.0,)]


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
def no_conflict(monkeypatch) -> None:
    """A value the column holds must not reach the LLM."""
    monkeypatch.setattr(ddl_node_mod, "generate_conflict_ddl", AsyncMock(
        side_effect=AssertionError("treated as a type conflict")))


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
    ("numeric(18,4)", 1.2345678),           # widened to numeric first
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
    table, client, no_heal, no_conflict, column_type, value,
):
    await _existing(table, column_type)
    body = await _send(client, table, {"v": value})
    assert body["terminal_status"] == "SUCCESS", body["terminal_reason"]
    assert [i["drift_type"] for i in body["trace_inspector"]["drift_items"]] == [
        "TYPE_WIDENING" if value == 1.2345678 else "NO_DRIFT"]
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
async def test_the_read_back_stops_a_value_the_inspector_let_through(
    table, client, no_heal, no_conflict, monkeypatch, column_type, value,
):
    """The safety net on its own: the inspector is made to accept everything."""
    monkeypatch.setattr(drift, "column_holds", lambda *_: True)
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


async def test_the_read_back_survives_a_schema_change_on_the_same_connection(db_conn):
    """psycopg prepares a statement after five runs; a new column used to break it."""
    await db_conn.execute("CREATE TABLE rb_prepared (id BIGSERIAL PRIMARY KEY, v integer)")

    async def put(value: str) -> None:
        payload = {"v": value}
        stmt = await build_insert("rb_prepared", payload, db_conn)
        await execute_verified_insert(stmt, "rb_prepared", payload, db_conn)

    for change in ("ADD COLUMN extra text", "ALTER COLUMN v TYPE text"):
        for _ in range(8):
            await put("1")
        await db_conn.execute(f"ALTER TABLE rb_prepared {change}")
        await put("007" if "TYPE" in change else "1")

# ═══════════════════════════════════════════════════════════════════════════════
# 3 — ALTER COLUMN ... TYPE may only keep every value
# ═══════════════════════════════════════════════════════════════════════════════

@pytest.mark.parametrize("old,change,kept", [
    # the rule engine's widenings (app/inspector/drift.py)
    ("integer", "BIGINT", True),
    ("smallint", "integer", True),
    ("smallint", "BIGINT", True),
    ("varchar(10)", "TEXT", True),
    ("real", "DOUBLE PRECISION", True),
    ("numeric(18,4)", "numeric", True),
    ("numeric", "decimal", True),
    # other lossless changes
    ("double precision", "text", True),
    ("jsonb", "text", True),
    ("timestamptz", "text USING v::text", True),
    ("integer[]", "text", True),
    ("varchar(10)", "varchar(20)", True),
    ("char(5)", "varchar(5)", True),
    ("numeric(10,2)", "numeric(12,4)", True),
    ("integer", "numeric(10,0)", True),
    ("bigint", "bigint USING v", True),
    # anything else
    ("double precision", "bigint", False),
    ("double precision", "numeric", False),
    ("double precision", "real", False),
    ("bigint", "integer", False),
    ("bigint", "double precision", False),
    ("numeric", "numeric(18,4)", False),
    ("numeric(10,2)", "numeric(10,4)", False),
    ("integer", "numeric(5,0)", False),
    ("text", "bigint", False),
    ("text", "varchar(10)", False),
    ("text", "jsonb", False),
    ("varchar(20)", "varchar(10)", False),
    ("json", "jsonb", False),
    ("timestamptz", "date", False),
    ("timestamptz", "timestamp", False),
    ("timestamptz", "timestamptz(0)", False),
    ("boolean", "integer", False),
    ("text", "text[] USING v::text[]", False),
    ("double precision", "text USING v::bigint::text", False),
    ("double precision", "text USING v::bigint", False),
    ("text", "text USING v::varchar", False),
])
async def test_which_type_changes_keep_every_value(db_conn, old, change, kept):
    await db_conn.execute(f"CREATE TABLE tc_probe (id BIGSERIAL PRIMARY KEY, v {old})")
    reason = await lossy_type_change(f"ALTER TABLE tc_probe ALTER COLUMN v TYPE {change}", db_conn)
    assert (reason is None) is kept, reason


async def _ratio(table: str) -> None:
    await _query(f"CREATE TABLE {table} (id BIGSERIAL PRIMARY KEY, "
                 "ingested_at TIMESTAMPTZ DEFAULT now(), ratio DOUBLE PRECISION)")
    await _query(f"INSERT INTO {table} (ratio) VALUES (1.75)")


async def _assert_untouched(table: str) -> None:
    assert await _types(table) == {"ratio": "double precision"}
    assert await _query(f"SELECT ratio FROM {table}") == [(1.75,)]
    assert await _query(
        "SELECT count(*) FROM schema_migration_log WHERE table_name = %s", table) == [(0,)]


@pytest.mark.parametrize("change", ["bigint", "text USING ratio::bigint::text"])
async def test_llm_narrowing_is_refused(table, client, monkeypatch, no_heal, change):
    await _ratio(table)
    monkeypatch.setattr(ddl_node_mod, "generate_conflict_ddl", AsyncMock(
        return_value=f"ALTER TABLE {table} ALTER COLUMN ratio TYPE {change}"))
    body = await _send(client, table, {"ratio": "n/a"})

    assert body["terminal_status"] == "DLQ", body["terminal_reason"]
    assert "Validation failed (SCHEMA_DIFF) for ratio: " in body["terminal_reason"]
    assert body["trace_execution"] is None
    no_heal.assert_not_awaited()
    await _assert_untouched(table)


def _proposal(table: str, ddl: str, column: str = "ratio", *, llm: bool) -> DDLProposal:
    return DDLProposal(
        ddl_statement=ddl, drift_type_label="TYPE_WIDENING", llm_generated=llm,
        requires_human_review=False, column_name=column, target_table=table)


async def test_cached_narrowing_is_held_for_review(table, client, monkeypatch, no_heal):
    await _ratio(table)
    cached = _proposal(table, f"ALTER TABLE {table} ALTER COLUMN ratio TYPE bigint", llm=True)
    monkeypatch.setattr(ddl_node_mod, "ddl_dedup", AsyncMock(return_value=[cached]))
    monkeypatch.setattr(ddl_node_mod, "generate_conflict_ddl", AsyncMock(
        side_effect=AssertionError("the cache was not used")))
    body = await _send(client, table, {"ratio": "n/a"})
    assert body["terminal_status"] == "PENDING_REVIEW", body["terminal_reason"]
    await _assert_untouched(table)


async def test_run_ddl_refuses_narrowing_on_its_own(table, client):
    await _ratio(table)
    proposal = _proposal(table, f"ALTER TABLE {table} ALTER COLUMN ratio TYPE bigint", llm=True)
    async with await psycopg.AsyncConnection.connect(_PLAIN_DSN) as conn:
        with pytest.raises(DDLExecutionError, match="could lose"):
            await run_ddl(proposal, {}, None, conn)
    await _assert_untouched(table)


async def test_the_rule_engine_still_widens_and_keeps_the_rows(table, client, no_heal):
    await _query(f"CREATE TABLE {table} (id BIGSERIAL PRIMARY KEY, "
                 "ingested_at TIMESTAMPTZ DEFAULT now(), a integer, b real, c varchar(3))")
    await _query(f"INSERT INTO {table} (a, b, c) VALUES (7, 1.5, 'abc')")
    body = await _send(client, table, {"a": 2**40, "b": 0.1, "c": "longer"})
    assert body["terminal_status"] == "SUCCESS", body["terminal_reason"]
    assert await _types(table) == {"a": "bigint", "b": "double precision", "c": "text"}
    assert await _query(f"SELECT a, b, c FROM {table} ORDER BY id") == [
        (7, 1.5, "abc"), (2**40, 0.1, "longer")]


# ═══════════════════════════════════════════════════════════════════════════════
# 4 — duplicate keys
# ═══════════════════════════════════════════════════════════════════════════════

@ROUTES
@pytest.mark.parametrize("body,key", [
    ('{"table": "@", "payload": {"amount": 1, "amount": 2}}', "amount"),
    ('{"table": "@", "payload": {"amount": 1, "amount": 1}}', "amount"),
    ('{"table": "@", "payload": {"amount": null, "amoun\\u0074": 2}}', "amount"),
    ('{"table": "@", "payload": {"meta": {"a": [{"deep": 1, "deep": 2}]}}}', "deep"),
    ('{"table": "other", "table": "@", "payload": {"a": 1}}', "table"),
    ('{"table": "@", "payload": {"a": 1}, "payload": {"a": 2}}', "payload"),
    ('{"table": "@", "source_id": "a", "source_id": "b", "payload": {"a": 1}}', "source_id"),
    ('{"table": "@", "payload": {"\\ud800": 1, "\\ud800": 2}}', "\\ud800"),
])
@pytest.mark.parametrize("headers", [{}, {"X-Source-ID": "crm"}])
async def test_a_duplicate_key_is_422_and_nothing_runs(
    table, client, spy, route, body, key, headers,
):
    r = await client.post(
        route, content=body.replace("@", table),
        headers={"Content-Type": "application/json", **headers})
    detail = _assert_detail_only(r, 422)["detail"]
    assert f"Duplicate key '{key}'" in detail
    assert spy.calls == 0
    assert await get_redis().keys("job:*") == []
    assert not await _exists(table)


async def test_equal_keys_in_different_objects_are_fine(table, client, no_heal, monkeypatch):
    monkeypatch.setattr(ddl_node_mod, "generate_nested_ddl", AsyncMock(
        return_value=f"ALTER TABLE {table} ADD COLUMN items JSONB"))
    body = await _send(client, table, {"items": [{"a": 1, "A": 2}, {"a": 3}]})
    assert body["terminal_status"] == "SUCCESS", body["terminal_reason"]
    assert await _query(f"SELECT items FROM {table}") == [([{"a": 1, "A": 2}, {"a": 3}],)]


# ═══════════════════════════════════════════════════════════════════════════════
# A number or text that cannot be kept is refused, in every source format
# ═══════════════════════════════════════════════════════════════════════════════

_FORMATS = {
    "flat_json": '{"table": "@", "payload": {"ok": 1, "amount": #}}',
    "nested_json": '{"meta": {"table": "@"}, "data": {"ok": 1, "amount": #}}',
    "key_value": '{"table": "@", "fields": [{"key": "ok", "value": 1}, {"key": "amount", "value": #}]}',
}
_ROUNDED = [
    "12345678901234567.89", "0.1234567890123456789", "-1.00000000000000000001", "1e400", "-1e400",
    "1e-400", "1e99999999999999999999", "NaN", "Infinity", "-Infinity",
    '{"deep": [1, {"x": 12345678901234567.89}]}', "[1.5, 1e400]",
]


@pytest.fixture(params=sorted(_FORMATS))
def send(request, client, table, monkeypatch):
    """POST one record whose "amount" is the given JSON text, in one source format."""
    monkeypatch.setattr(settings, "source_adapters", {"src": request.param})

    async def post(value: str):
        body = _FORMATS[request.param].replace("@", table).replace("#", value)
        return await client.post("/ingest/sync", content=body.encode(), headers={
            "Content-Type": "application/json", "X-Source-ID": "src"})

    return post


@pytest.mark.parametrize("value", _ROUNDED)
async def test_a_number_that_would_change_is_422(send, table, spy, value):
    detail = _assert_detail_only(await send(value), 422)["detail"]
    assert "'amount' holds a number that cannot be stored exactly" in detail
    assert "12345678901234567" not in detail
    assert spy.calls == 0 and not await _exists(table)


@pytest.mark.parametrize("value, says", [
    ('"a\\u0000b"', "NUL"), ('{"a": ["\\u0000"]}', "NUL"), ('{"\\u0000": 1}', "NUL"),
    ('"\\ud800"', "surrogate"), ('{"\\udc00x": 1}', "surrogate"),
])
async def test_text_postgres_cannot_store_is_422(send, table, spy, value, says):
    detail = _assert_detail_only(await send(value), 422)["detail"]
    assert "'amount' holds" in detail and says in detail
    assert spy.calls == 0 and not await _exists(table)


@pytest.mark.parametrize("value, stored", [
    ("0.1", "0.1"), ("1.10", "1.1"), ("1e5", "100000"), ("-0.5", "-0.5"), ("5e-324", "5e-324"),
    ("1.7976931348623157e308", "1.7976931348623157e+308"),
    ("123456789012345678901234567890", "123456789012345678901234567890"),
    ('"12345678901234567.89"', "12345678901234567.89"), ('"\\ud83d\\ude00"', "\U0001f600"),
])
async def test_a_value_that_can_be_kept_is(send, table, value, stored):
    response = await send(value)
    assert response.json()["terminal_status"] == "SUCCESS", response.text
    rows = await _query(f"SELECT amount::text AS amount FROM {table}")
    assert rows == [(stored,)]


async def test_a_long_decimal_as_a_string_is_exact_in_a_numeric_column(send, table):
    async with await psycopg.AsyncConnection.connect(_PLAIN_DSN, autocommit=True) as conn:
        await conn.execute(
            f"CREATE TABLE {table} (id BIGSERIAL PRIMARY KEY, ok INT, amount NUMERIC)")
    assert (await send('"12345678901234567.89"')).json()["terminal_status"] == "SUCCESS"
    rows = await _query(f"SELECT amount::text AS amount FROM {table}")
    assert rows == [("12345678901234567.89",)]


def test_keys_the_adapter_ignores_may_hold_any_number():
    normalized = FlatJsonAdapter().normalize(b'{"table": "t", "payload": {"a": 1}, "ts": 1e400}')
    assert schema_normalizer.validate(normalized).payload == {"a": 1}


def test_a_deeply_nested_value_is_checked_without_recursion():
    value = []
    for _ in range(50_000):
        value = [value]
    normalized = NormalizedPayload(target_table="t", payload={"a": value}, source_id="s")
    assert schema_normalizer.validate(normalized).payload["a"] is value

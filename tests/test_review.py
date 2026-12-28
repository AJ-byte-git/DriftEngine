"""
tests/test_review.py
────────────────────
Sessions H4 and H5: PATCH /dashboard/migration/{id}/review runs an approved type change
(checked again, in one transaction with the log row) and never claims that a change ran
when it did not; /dashboard/review/pending says which items can be approved.

A PENDING_REVIEW row with column_name set was never executed; one without (older
versions) was.

Postgres: etl_test (localhost:5433).  Redis: DB 15 on localhost:6380.  LLM stubbed.
"""

from __future__ import annotations

import asyncio
import json
from decimal import Decimal
from unittest.mock import AsyncMock

import psycopg
import pytest

from app.agent.rule_engine import DDLProposal
from app.cache import schema_cache
from app.config import settings
from app.execution import ddl_runner
from app.execution.ddl_runner import DDLExecutionError, run_ddl
from app.graph.nodes import ddl_node as ddl_node_mod
from app.inspector.catalog import get_columns
from app.routers import dashboard
from app.validation.type_change import column_after

from tests.test_connectivity_guard import (  # noqa: F401 — fixtures
    _PLAIN_DSN,
    dead_primary,
    live_primary,
)
from tests.test_exact_values import _send, _types, no_heal  # noqa: F401 — fixture
from tests.test_ingest_hardening import _query
from tests.test_ingest_route import (  # noqa: F401 — fixtures
    client,
    fake_embeddings,
    table,
    workers,
)

SECRET = "s3cret-value"


async def _row(table: str, column: str | None, status: str = "PENDING_REVIEW",
               ddl: str = "x", payload: dict | None = None) -> int:
    rows = await _query(
        "INSERT INTO schema_migration_log (table_name, column_name, ddl_statement, "
        "drift_type, status, triggered_by_payload, applied_at) "
        "VALUES (%s, %s, %s, 'LLM_GENERATED', %s, %s, '2020-01-01Z') RETURNING id",
        table, column, ddl, status, None if payload is None else json.dumps(payload))
    return rows[0][0]


async def _state(migration_id: int) -> tuple:
    rows = await _query(
        "SELECT status, reviewed_by FROM schema_migration_log WHERE id = %s", migration_id)
    return rows[0]


async def _applied_year(migration_id: int) -> int:
    rows = await _query("SELECT extract(year FROM applied_at)::int FROM schema_migration_log "
                        "WHERE id = %s", migration_id)
    return rows[0][0]


async def _review(client, migration_id: int, action: str, name: str = "sam"):
    return await client.patch(f"/dashboard/migration/{migration_id}/review",
                              json={"action": action, "reviewer_name": name})


@pytest.fixture
async def orders(table):
    """One stored row; amount is numeric(18,4)."""
    await _query(f"CREATE TABLE {table} (id BIGSERIAL PRIMARY KEY, "
                 "ingested_at TIMESTAMPTZ DEFAULT now(), amount numeric(18,4), note text)")
    await _query(f"INSERT INTO {table} (amount) VALUES (12.3456)")
    return table


ORDERS = {"amount": "numeric(18,4)", "note": "text"}


async def _proposal(table: str, new_type: str = "TEXT", value: object = SECRET) -> int:
    return await _row(table, "amount", payload={"amount": value},
                      ddl=f"ALTER TABLE {table} ALTER COLUMN amount TYPE {new_type}")


async def _assert_untouched(table: str, row: int) -> None:
    assert await _types(table) == ORDERS
    assert await _state(row) == ("PENDING_REVIEW", None)
    assert await _applied_year(row) == 2020


# ═══════════════════════════════════════════════════════════════════════════════
# Only the log row changes
# ═══════════════════════════════════════════════════════════════════════════════

async def test_an_old_executed_row_can_still_be_approved(table, client):
    row = await _row(table, None)
    r = await _review(client, row, "approve", "  sam  ")
    assert r.status_code == 200, r.text
    assert r.json() == {
        "id": row, "status": "APPLIED", "reviewed_by": "sam", "executed": False}
    assert await _state(row) == ("APPLIED", "sam")
    assert await _applied_year(row) == 2020


@pytest.mark.parametrize("column", ["amount", None])
async def test_both_kinds_can_be_rejected(table, client, column):
    row = await _row(table, column)
    r = await _review(client, row, "reject")
    assert r.status_code == 200, r.text
    assert r.json() == {
        "id": row, "status": "ROLLED_BACK", "reviewed_by": "sam", "executed": False}
    assert await _state(row) == ("ROLLED_BACK", "sam")


async def test_rejecting_a_type_change_does_not_run_it(orders, client):
    row = await _proposal(orders)
    assert (await _review(client, row, "reject")).json()["executed"] is False
    assert await _types(orders) == ORDERS


@pytest.mark.parametrize("action", ["approve", "reject"])
@pytest.mark.parametrize("status", ["APPLIED", "ROLLED_BACK"])
@pytest.mark.parametrize("column", ["amount", None])
async def test_only_a_pending_row_can_be_reviewed(table, client, action, status, column):
    row = await _row(table, column, status)
    r = await _review(client, row, action)
    assert r.status_code == 409
    assert r.json() == {
        "detail": f"Migration {row} is not waiting for review (status {status})."}
    assert await _state(row) == (status, None)


async def test_an_unknown_migration_is_404(table, client):
    r = await _review(client, 2**62, "approve")
    assert (r.status_code, r.json()) == (404, {"detail": f"Migration {2**62} not found."})


@pytest.mark.parametrize("body", [
    {"action": "run", "reviewer_name": "sam"}, {"action": "approve", "reviewer_name": " "}])
async def test_a_bad_request_is_422(table, client, body):
    row = await _row(table, None)
    r = await client.patch(f"/dashboard/migration/{row}/review", json=body)
    assert r.status_code == 422
    assert await _state(row) == ("PENDING_REVIEW", None)


async def test_pending_items_say_whether_they_can_be_approved(orders, client):
    change, executed = await _proposal(orders), await _row(orders, None)
    shadow = await _row(orders, "amount",
                        ddl=f"ALTER TABLE {orders} ADD COLUMN amount_text TEXT")
    r = await client.get("/dashboard/review/pending")
    items = {m["id"]: (m["approvable"], m["column_name"])
             for m in r.json()["pending_migrations"] if m["table_name"] == orders}
    assert items == {
        change: (True, "amount"), executed: (True, None), shadow: (False, "amount")}


# ═══════════════════════════════════════════════════════════════════════════════
# Approving runs the change
# ═══════════════════════════════════════════════════════════════════════════════

async def test_approving_changes_the_column_and_the_log_row(orders, client):
    row = await _proposal(orders)
    await schema_cache.set_schema(orders, {"amount": "numeric"})
    r = await _review(client, row, "approve", " sam ")
    assert (r.status_code, r.json()) == (
        200, {"id": row, "status": "APPLIED", "reviewed_by": "sam", "executed": True})
    assert await _types(orders) == ORDERS | {"amount": "text"}
    assert await _query(f"SELECT amount FROM {orders}") == [("12.3456",)]
    assert await _state(row) == ("APPLIED", "sam")
    assert await _applied_year(row) > 2020
    assert await schema_cache.get_schema(orders) is None


async def test_a_numeric_string_with_too_many_digits_widens(orders, client):
    row = await _proposal(orders, "NUMERIC(24,8)", "1.23456789")
    assert (await _review(client, row, "approve")).status_code == 200
    assert await _types(orders) == ORDERS | {"amount": "numeric(24,8)"}


async def test_the_whole_path(orders, client, no_heal, monkeypatch):
    """Conflict → approve → the same value is stored; the dead letter is not replayed."""
    llm = AsyncMock(return_value=f"ALTER TABLE {orders} ALTER COLUMN amount TYPE TEXT")
    monkeypatch.setattr(ddl_node_mod, "generate_conflict_ddl", llm)
    assert (await _send(client, orders, {"amount": "pending"}))["terminal_status"] == "DLQ"
    [(row,)] = await _query(
        "SELECT id FROM schema_migration_log WHERE table_name = %s", orders)
    assert (await _review(client, row, "approve")).json()["executed"] is True

    assert await _query(f"SELECT amount FROM {orders}") == [("12.3456",)]
    assert await _query("SELECT resolved FROM dlq_ingestion_failures "
                        "WHERE target_table = %s", orders) == [(False,)]
    for value in ("waived", 7):
        body = await _send(client, orders, {"amount": value})
        assert body["terminal_status"] == "SUCCESS", body["terminal_reason"]
    assert await _query(f"SELECT amount FROM {orders} ORDER BY id") == [
        ("12.3456",), ("waived",), ("7",)]
    assert llm.await_count == 1


async def test_a_cache_failure_is_not_an_error(orders, client, monkeypatch):
    def broken():
        raise ConnectionError("redis is down")
    monkeypatch.setattr(schema_cache, "get_redis", broken)
    row = await _proposal(orders)
    r = await _review(client, row, "approve")
    assert (r.status_code, r.json()["executed"]) == (200, True)
    assert await _types(orders) == ORDERS | {"amount": "text"}


# ═══════════════════════════════════════════════════════════════════════════════
# 409 — the change is refused, and nothing is changed
# ═══════════════════════════════════════════════════════════════════════════════

@pytest.mark.parametrize("ddl,payload,reason", [
    # not a type change of this column
    ("ALTER TABLE {t} ADD COLUMN amount_text TEXT", {"amount": SECRET}, "only be rejected"),
    ("ALTER TABLE {t} ALTER COLUMN note TYPE TEXT", {"amount": SECRET}, "only be rejected"),
    ("ALTER TABLE other ALTER COLUMN amount TYPE TEXT", {"amount": SECRET},
     "only be rejected"),
    ("ALTER TABLE {t} ALTER COLUMN amount TYPE TEXT; DROP TABLE {t}", {"amount": SECRET},
     "only be rejected"),
    ("DROP TABLE {t}", {"amount": SECRET}, "only be rejected"),
    ("not sql", {"amount": SECRET}, "only be rejected"),
    # lossy
    ("ALTER TABLE {t} ALTER COLUMN amount TYPE bigint", {"amount": 5}, "stored data"),
    ("ALTER TABLE {t} ALTER COLUMN amount TYPE numeric(18,2)", {"amount": 5}, "stored data"),
    ("ALTER TABLE {t} ALTER COLUMN amount TYPE TEXT USING amount::bigint::text",
     {"amount": SECRET}, "only be rejected|stored data"),
    # lossless, but it would not hold the value
    ("ALTER TABLE {t} ALTER COLUMN amount TYPE numeric(18,4)", {"amount": SECRET},
     "would not help"),
    ("ALTER TABLE {t} ALTER COLUMN amount TYPE numeric", {"amount": SECRET},
     "would not help"),
    ("ALTER TABLE {t} ALTER COLUMN amount TYPE numeric(20,6)", {"amount": "1.23456789"},
     "would not help"),
    # the value is not known
    ("ALTER TABLE {t} ALTER COLUMN amount TYPE TEXT", None, "no way to check"),
    ("ALTER TABLE {t} ALTER COLUMN amount TYPE TEXT", {"note": SECRET}, "no way to check"),
    ("ALTER TABLE {t} ALTER COLUMN amount TYPE TEXT", {"amount": None}, "no way to check"),
])
async def test_a_change_that_must_not_run(orders, client, ddl, payload, reason):
    row = await _row(orders, "amount", ddl=ddl.format(t=orders), payload=payload)
    r = await _review(client, row, "approve")
    assert r.status_code == 409, r.text
    assert set(r.json()) == {"detail"}
    assert any(part in r.json()["detail"] for part in reason.split("|"))
    assert SECRET not in r.text and "1.23456789" not in r.text
    await _assert_untouched(orders, row)
    assert await _query(f"SELECT amount FROM {orders}") == [(Decimal("12.3456"),)]
    assert (await _review(client, row, "reject")).status_code == 200


async def test_the_table_or_the_column_is_gone(orders, client):
    row = await _proposal(orders)
    await _query(f"ALTER TABLE {orders} DROP COLUMN amount")
    r = await _review(client, row, "approve")
    assert (r.status_code, r.json()["detail"]) == (
        409, f"Column {orders}.amount no longer exists.")
    await _query(f"DROP TABLE {orders}")
    r = await _review(client, row, "approve")
    assert (r.status_code, r.json()["detail"]) == (409, f"Table {orders} no longer exists.")
    assert await _state(row) == ("PENDING_REVIEW", None)


async def test_the_column_type_has_changed_since_the_proposal(orders, client):
    """Checked against the live schema: text → numeric(24,8) would not be lossless."""
    row = await _proposal(orders, "NUMERIC(24,8)", "1.23456789")
    await _query(f"ALTER TABLE {orders} ALTER COLUMN amount TYPE TEXT")
    r = await _review(client, row, "approve")
    assert r.status_code == 409 and "stored data" in r.json()["detail"]
    assert await _types(orders) == ORDERS | {"amount": "text"}


async def test_postgres_refuses_the_change(orders, client):
    """Its message is not passed on, only the kind of error."""
    await _query(f"CREATE VIEW {orders}_v AS SELECT amount FROM {orders}")
    try:
        row = await _proposal(orders)
        r = await _review(client, row, "approve")
        assert r.status_code == 409
        assert "(FeatureNotSupported)" in r.json()["detail"]
        assert f"{orders}_v" not in r.text and "rule" not in r.text
        await _assert_untouched(orders, row)
    finally:
        await _query(f"DROP VIEW {orders}_v")


# ═══════════════════════════════════════════════════════════════════════════════
# 503 and 500 — nothing is changed
# ═══════════════════════════════════════════════════════════════════════════════

async def test_the_table_is_locked_for_too_long(orders, client, monkeypatch):
    monkeypatch.setattr(ddl_runner, "REVIEW_LOCK_TIMEOUT_S", 0.3)
    row = await _proposal(orders)
    async with await psycopg.AsyncConnection.connect(_PLAIN_DSN) as other:
        await other.execute(f"INSERT INTO {orders} (amount) VALUES (1)")
        r = await _review(client, row, "approve")
        assert (r.status_code, r.json()) == (
            503, {"detail": "The table is in use. Nothing was changed; try again."})
        await _assert_untouched(orders, row)
    assert (await _review(client, row, "approve")).status_code == 200


async def test_the_change_takes_too_long(orders, client, monkeypatch):
    monkeypatch.setattr(ddl_runner, "REVIEW_TIMEOUT_S", 1.0)
    slow = f"{orders}_slow"
    function = (f"CREATE OR REPLACE FUNCTION {slow}(anyelement) RETURNS boolean "
                "LANGUAGE plpgsql AS $$ BEGIN PERFORM pg_sleep({}); RETURN true; END $$")
    await _query(function.format(0))
    try:
        await _query(f"ALTER TABLE {orders} ADD CHECK ({slow}(amount))")
        await _query(function.format(10))       # runs when the column is rewritten
        row = await _proposal(orders)
        r = await _review(client, row, "approve")
        assert (r.status_code, r.json()) == (503, {
            "detail": "The change took too long and was stopped. Nothing was changed."})
        await _assert_untouched(orders, row)
    finally:
        await _query(f"DROP FUNCTION {slow} CASCADE")


@pytest.mark.parametrize("action", ["approve", "reject"])
async def test_no_database(dead_primary, client, monkeypatch, action):
    monkeypatch.setattr(dashboard, "_REVIEW_POOL_TIMEOUT_S", 0.3)
    r = await _review(client, 1, action)
    assert r.status_code == 503
    assert r.json()["detail"].startswith("The database is not available.")


async def test_the_limits_stay_below_the_cli_timeout():
    assert dashboard._REVIEW_POOL_TIMEOUT_S + ddl_runner.REVIEW_TIMEOUT_S < 30


async def test_the_ddl_is_rolled_back_if_the_log_row_cannot_be_written(orders, client):
    """PostgreSQL text cannot hold NUL, so the UPDATE after the DDL fails."""
    row = await _proposal(orders)
    r = await _review(client, row, "approve", "s\0m")
    assert (r.status_code, r.json()) == (500, {"detail": "Failed to review the migration."})
    await _assert_untouched(orders, row)


async def test_the_limits_do_not_stay_on_the_pooled_connection(orders, client, live_primary):
    await _review(client, await _proposal(orders), "approve")
    async with live_primary.connection() as conn:
        for name in ("lock_timeout", "statement_timeout"):
            assert await (await conn.execute(f"SHOW {name}")).fetchone() == ("0",)


# ═══════════════════════════════════════════════════════════════════════════════
# Concurrency
# ═══════════════════════════════════════════════════════════════════════════════

@pytest.mark.parametrize("second_action", ["approve", "reject"])
async def test_of_two_reviews_only_one_wins(orders, client, second_action):
    row = await _proposal(orders)
    first, second = await asyncio.gather(
        _review(client, row, "approve", "a"), _review(client, row, second_action, "b"))
    assert sorted([first.status_code, second.status_code]) == [200, 409]
    winner = first if first.status_code == 200 else second
    assert await _state(row) == (winner.json()["status"], winner.json()["reviewed_by"])
    changed = {"amount": "text"} if winner.json()["executed"] else {}
    assert await _types(orders) == ORDERS | changed


async def _wait_for_lock(table: str) -> None:
    """Until some connection is waiting for a lock on *table*."""
    for _ in range(100):
        if await _query("SELECT 1 FROM pg_locks WHERE relation = %s::regclass "
                        "AND NOT granted", table):
            return
        await asyncio.sleep(0.05)
    raise AssertionError(f"nobody waits for {table}")


async def test_a_second_approval_while_the_first_is_running(orders, client):
    """409 at once, not a lock timeout; the first one is not disturbed."""
    row = await _proposal(orders)
    async with await psycopg.AsyncConnection.connect(_PLAIN_DSN) as other:
        await other.execute(f"INSERT INTO {orders} (amount) VALUES (1)")
        first = asyncio.create_task(_review(client, row, "approve", "a"))
        await _wait_for_lock(orders)
        second = await _review(client, row, "approve", "b")
        assert (second.status_code, second.json()) == (409, {
            "detail": f"Migration {row} is being reviewed by someone else right now."})
        assert not first.done()
    assert (await first).status_code == 200
    assert await _state(row) == ("APPLIED", "a")
    # The INSERT that was in flight is there too.
    assert await _query(f"SELECT amount FROM {orders} ORDER BY id") == [
        ("12.3456",), ("1.0000",)]


async def test_approval_while_the_worker_writes_the_table(
    orders, client, no_heal, monkeypatch,
):
    """Every payload ends in the table with its exact value, or in the DLQ."""
    monkeypatch.setattr(settings, "rate_limit_burst", 1000)
    monkeypatch.setattr(settings, "rate_limit_per_minute", 1000)
    monkeypatch.setattr(ddl_node_mod, "generate_conflict_ddl", AsyncMock(
        return_value=f"ALTER TABLE {orders} ALTER COLUMN amount TYPE TEXT"))
    row = await _proposal(orders)
    values = [f"word{i}" if i % 3 == 0 else i + 0.25 if i % 3 == 1 else i
              for i in range(1, 61)]
    sending = [asyncio.create_task(_send(client, orders, {"amount": v, "note": f"n{i}"}))
               for i, v in enumerate(values)]
    while (await _query(f"SELECT count(*) FROM {orders}"))[0][0] < 6:
        await asyncio.sleep(0.01)
    r = await _review(client, row, "approve")
    assert r.status_code == 200, r.text
    assert not all(task.done() for task in sending)         # it really was in between
    bodies = await asyncio.gather(*sending)

    stored = dict(await _query(f"SELECT note, amount FROM {orders} WHERE note IS NOT NULL"))
    dead = dict(await _query(
        "SELECT raw_payload->>'note', raw_payload->'amount' FROM dlq_ingestion_failures "
        "WHERE target_table = %s", orders))
    assert len(stored) + len(dead) == len(values)
    for i, (value, body) in enumerate(zip(values, bodies)):
        note = f"n{i}"
        if body["terminal_status"] == "SUCCESS":
            same = stored[note] == value if isinstance(value, str) else (
                Decimal(stored[note]) == Decimal(repr(value)))
            assert same, (value, stored[note])
        else:
            assert body["terminal_status"] == "DLQ" and dead[note] == value
            assert isinstance(value, str)                   # only the conflicts
    assert any(isinstance(v, str) and f"n{i}" in stored for i, v in enumerate(values))
    assert await _query(f"SELECT count(*) FROM {orders}") == [(len(stored) + 1,)]


async def test_a_worker_widening_cannot_undo_an_approved_change(orders):
    """The worker checked nothing yet when the approval commits: it must see the new type.

    Checked against the old numeric(18,4), NUMERIC(20,6) is a widening.  Run against the
    approved numeric(38,10), it would round 0.1234567891.
    """
    proposal = DDLProposal(
        ddl_statement=f"ALTER TABLE {orders} ALTER COLUMN amount TYPE NUMERIC(20,6)",
        drift_type_label="TYPE_WIDENING", llm_generated=False, requires_human_review=False,
        rag_context_used=None, column_name="amount", target_table=orders)
    async with (
        await psycopg.AsyncConnection.connect(_PLAIN_DSN) as approval,
        await psycopg.AsyncConnection.connect(_PLAIN_DSN) as worker,
    ):
        await approval.execute(f"ALTER TABLE {orders} ALTER COLUMN amount TYPE numeric(38,10)")
        await approval.execute(f"INSERT INTO {orders} (amount) VALUES (0.1234567891)")
        running = asyncio.create_task(run_ddl(proposal, {}, None, worker))
        await _wait_for_lock(orders)
        await approval.commit()
        with pytest.raises(DDLExecutionError, match="could lose or alter"):
            await running
    assert await _types(orders) == ORDERS | {"amount": "numeric(38,10)"}
    assert (Decimal("0.1234567891"),) in await _query(f"SELECT amount FROM {orders}")


# ═══════════════════════════════════════════════════════════════════════════════
# column_after: the parsed type is the type PostgreSQL makes of it
# ═══════════════════════════════════════════════════════════════════════════════

@pytest.mark.parametrize("new_type", [
    "text", "varchar", "varchar(20)", "character varying(7)", "char(4)", "char", "smallint",
    "int", "int8", "numeric", "numeric(12)", "decimal(12,3)", "real", "float", "float(10)",
    "double precision", "boolean", "date", "json", "jsonb", "uuid", "time", "time(3)",
    "timestamp", "timestamp(0)", "timestamptz", "timestamp(2) with time zone",
    "pg_catalog.int4",
])
async def test_column_after_agrees_with_postgres(db_conn, new_type):
    await db_conn.execute("CREATE TABLE h5_types (c text)")
    ddl = f"ALTER TABLE h5_types ALTER COLUMN c TYPE {new_type}"
    await db_conn.execute(f"{ddl} USING NULL::{new_type}")
    [live] = await get_columns("h5_types", db_conn)
    parsed = column_after(ddl)
    assert parsed.data_type == live.data_type
    assert parsed.character_maximum_length == live.character_maximum_length
    if live.data_type == "numeric":
        assert (parsed.numeric_precision, parsed.numeric_scale) == (
            live.numeric_precision, live.numeric_scale)
    if live.datetime_precision is not None and live.data_type != "date":
        # None stands for the default, six digits.
        assert (parsed.datetime_precision, live.datetime_precision) in (
            (None, 6), (live.datetime_precision, live.datetime_precision))


@pytest.mark.parametrize("sql", [
    "ALTER TABLE t ADD COLUMN c text", "INSERT INTO t (c) VALUES (1)",
    "ALTER TABLE t ALTER COLUMN c TYPE text[]", "ALTER TABLE t ALTER COLUMN c TYPE inet"])
def test_column_after_does_not_guess(sql):
    assert column_after(sql) is None

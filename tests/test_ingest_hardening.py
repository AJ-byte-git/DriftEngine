"""
tests/test_ingest_hardening.py
──────────────────────────────
SQL injection through payload keys and table names, and data loss through upper-case
names.  Each layer is tested on its own as well as end to end:

  A  the gateway rejects or lower-cases names            (HTTP route)
  B1 validation rejects what the gateway missed          (jobs enqueued past the gateway)
  B2 execution refuses what validation missed            (run_ddl / execute_insert called directly)
  B3 the database call cannot run a second statement     (execute_single called directly)

A throwaway canary table is the thing every exploit tries to drop.

Postgres: etl_test (localhost:5433).  Redis: DB 15 on localhost:6380.
"""

from __future__ import annotations

import re
from pathlib import Path
from unittest.mock import AsyncMock
from uuid import uuid4

import psycopg
import pytest

from app.agent import llm_agent
from app.agent.rule_engine import DDLProposal
from app.cache import get_redis
from app.db import metadata_tables
from app.db.connection import execute_single
from app.db.identifiers import check_target_table
from app.execution.ddl_runner import DDLExecutionError, run_ddl
from app.execution.insert_builder import InsertStatement, build_insert
from app.execution.query_runner import InsertExecutionError, execute_insert
from app.graph.nodes import ddl_node as ddl_node_mod
from app.healing.loop import _rebuild_statement_from_sql
from app.inspector.catalog import bootstrap_user_table
from app.queue.jobs import enqueue_job, wait_for_job
from app.queue.streams import assign_worker, worker_stream_name
from app.routers import dashboard

from tests.test_connectivity_guard import _PLAIN_DSN, live_primary  # noqa: F401 — fixture
from tests.test_ingest_route import (  # noqa: F401 — fixtures
    _assert_detail_only,
    client,
    fake_embeddings,
    spy,
    table,
    workers,
)

ROUTES = pytest.mark.parametrize("route", ["/ingest", "/ingest/sync"])


async def _query(sql: str, *params) -> list[tuple]:
    async with await psycopg.AsyncConnection.connect(_PLAIN_DSN, autocommit=True) as conn:
        cur = await conn.execute(sql, params or None)
        return await cur.fetchall() if cur.description else []


async def _exists(name: str) -> bool:
    return (await _query("SELECT to_regclass(%s) IS NOT NULL", f"public.{name}"))[0][0]


async def _columns(name: str) -> list[str]:
    rows = await _query(
        "SELECT column_name FROM information_schema.columns WHERE table_schema = 'public' "
        "AND table_name = %s ORDER BY ordinal_position", name)
    return [r[0] for r in rows]


@pytest.fixture
async def canary():
    name = f"canary_{uuid4().hex[:10]}"
    await _query(f"CREATE TABLE {name} (id INT)")
    try:
        yield name
    finally:
        await _query(f"DROP TABLE IF EXISTS {name}")


@pytest.fixture
async def scratch():
    """A committed table with one TEXT column, dropped afterwards."""
    name = f"hard_{uuid4().hex[:10]}"
    await _query(f"CREATE TABLE {name} (id BIGSERIAL PRIMARY KEY, note TEXT)")
    try:
        yield name
    finally:
        await _query(f"DROP TABLE IF EXISTS {name}")


@pytest.fixture
def no_llm(monkeypatch):
    """No provider answers, so healing dead-letters without a network call."""
    down = AsyncMock(side_effect=llm_agent.LLMMissingKeyError("stubbed"))
    monkeypatch.setattr(llm_agent, "_call_groq", down)
    monkeypatch.setattr(llm_agent, "_call_gemini", down)


async def _run_past_the_gateway(table: str, payload: dict) -> dict:
    """Run a job the gateway never saw (an old queue entry, a future producer)."""
    job_id = str(uuid4())
    await enqueue_job(job_id, "default", table, payload)
    job = await wait_for_job(job_id, 20)
    assert job is not None
    return job


def _ddl_injection(canary: str) -> str:
    return f"note TEXT; DROP TABLE {canary}; --"


def _insert_injection() -> str:
    # Valid as ONE statement, so only identifier checks stop it.
    return "id) SELECT 777 WHERE $1::text IS NULL RETURNING id --"


# ═══════════════════════════════════════════════════════════════════════════════
# Layer A — the gateway
# ═══════════════════════════════════════════════════════════════════════════════

class TestGatewayRejects:

    @ROUTES
    async def test_injection_key_is_422_and_nothing_runs(self, table, client, spy, canary, route):
        key = _ddl_injection(canary)
        r = await client.post(route, json={"table": table, "payload": {"ok": 1, key: "x"}})
        assert "DROP TABLE" in _assert_detail_only(r, 422)["detail"]     # names the key
        assert await _exists(canary)
        assert not await _exists(table)
        assert spy.calls == 0
        assert await get_redis().keys("job:*") == []

    async def test_injection_key_with_null_value_is_422(self, table, client, spy):
        r = await client.post(
            "/ingest/sync", json={"table": table, "payload": {_insert_injection(): None}})
        _assert_detail_only(r, 422)
        assert spy.calls == 0

    @pytest.mark.parametrize("name", [
        *sorted(metadata_tables.SYSTEM_TABLES), "Ingestion_Jobs", "pg_authid", "PG_class"])
    async def test_system_tables_are_422(self, client, spy, name):
        r = await client.post("/ingest/sync", json={"table": name, "payload": {"a": 1}})
        assert "system table" in _assert_detail_only(r, 422)["detail"]
        assert spy.calls == 0

    async def test_colliding_keys_are_422(self, table, client, spy):
        r = await client.post(
            "/ingest/sync", json={"table": table, "payload": {"userName": 1, "username": 2}})
        detail = _assert_detail_only(r, 422)["detail"]
        assert "'userName'" in detail and "'username'" in detail
        assert spy.calls == 0


class TestContentType:
    """Without a preflight, any web page could POST to an API on localhost."""

    @ROUTES
    @pytest.mark.parametrize("content_type", [
        None, "", "text/plain", "text/plain;charset=UTF-8", "application/x-www-form-urlencoded",
        "multipart/form-data; boundary=x", "text/plain; application/json",
        "application/jsonp", "application/problem+json"])
    async def test_other_types_are_415(self, table, client, spy, route, content_type):
        headers = {} if content_type is None else {"Content-Type": content_type}
        r = await client.post(
            route, content=f'{{"table": "{table}", "payload": {{"a": 1}}}}'.encode(),
            headers=headers)
        _assert_detail_only(r, 415)
        assert spy.calls == 0

    @pytest.mark.parametrize("content_type", [
        "application/json", "application/json; charset=utf-8", "Application/JSON"])
    async def test_json_is_accepted(self, client, content_type):
        # 422, not 415: the body was read and judged.
        r = await client.post("/ingest", content=b"{}", headers={"Content-Type": content_type})
        assert r.status_code == 422

    async def test_preflight_from_another_origin_is_refused(self, client):
        ask = {"Access-Control-Request-Method": "POST",
               "Access-Control-Request-Headers": "content-type"}
        evil = await client.options("/ingest", headers={**ask, "Origin": "https://evil.example"})
        assert evil.status_code == 400
        assert "access-control-allow-origin" not in evil.headers
        ours = await client.options("/ingest", headers={**ask, "Origin": "http://localhost:9999"})
        assert ours.status_code == 200


# ═══════════════════════════════════════════════════════════════════════════════
# Lower-casing, end to end
# ═══════════════════════════════════════════════════════════════════════════════

class TestLowerCasing:

    async def test_upper_case_names_are_stored_and_drift_only_once(self, table, client):
        nested = {"innerKey": {"Deep": 1}, "innerkey": 2, "a b; --": 3}
        body = {"table": table.upper(), "payload": {"userName": "alice", "QTY": 3}}
        first = (await client.post("/ingest/sync", json=body)).json()
        assert (first["terminal_status"], first["table"]) == ("SUCCESS", table)
        assert await _query(f"SELECT username, qty FROM {table}") == [("alice", 3)]

        second = (await client.post("/ingest/sync", json=body)).json()
        assert second["terminal_status"] == "SUCCESS"
        assert second["trace_inspector"]["has_drift"] is False
        assert await _query(f"SELECT username, qty FROM {table}") == [("alice", 3)] * 2

        # Nested keys are data: stored exactly as sent.
        await _query(f"ALTER TABLE {table} ADD COLUMN extra JSONB")
        third = await client.post(
            "/ingest/sync", json={"table": table, "payload": {"Extra": nested}})
        assert third.json()["terminal_status"] == "SUCCESS"
        assert await _query(f"SELECT extra FROM {table} WHERE extra IS NOT NULL") == [(nested,)]

    async def test_every_consumer_sees_the_lower_case_name(self, table, client, workers):
        await workers.stop()                                     # leave the job on its stream
        r = await client.post(
            "/ingest", json={"table": table.upper(), "payload": {"userName": 1}},
            headers={"X-Idempotency-Key": "case"})
        job_id = r.json()["job_id"]
        entries = await get_redis().xrange(worker_stream_name(assign_worker(table)))
        assert [(f["job_id"], f["target_table"], f["payload"]) for _, f in entries] == [
            (job_id, table, '{"username": 1}')]
        assert await _query("SELECT target_table, raw_payload FROM ingestion_jobs WHERE id = %s",
                            job_id) == [(table, {"username": 1})]
        # The lower-case spelling is the same request for idempotency.
        again = await client.post(
            "/ingest", json={"table": table, "payload": {"username": 1}},
            headers={"X-Idempotency-Key": "case"})
        assert again.status_code == 202 and again.json()["job_id"] == job_id

    async def test_longest_name_works(self, table, client):
        key = "k" * 63
        r = await client.post("/ingest/sync", json={"table": table, "payload": {key: "v"}})
        assert r.json()["terminal_status"] == "SUCCESS"
        assert await _query(f"SELECT {key} FROM {table}") == [("v",)]


# ═══════════════════════════════════════════════════════════════════════════════
# Layer B1 — validation, with the gateway bypassed
# ═══════════════════════════════════════════════════════════════════════════════

class TestValidationWithoutTheGateway:

    async def test_ddl_injection_is_not_executed(self, table, canary):
        job = await _run_past_the_gateway(table, {_ddl_injection(canary): "x"})
        assert job["terminal_status"] == "DLQ"
        assert "exactly one SQL statement" in job["terminal_reason"]
        assert await _exists(canary)
        assert await _columns(table) == ["id", "ingested_at"]

    async def test_second_subcommand_is_not_executed(self, table):
        job = await _run_past_the_gateway(table, {"note TEXT, ADD COLUMN extra": "x"})
        assert job["terminal_status"] == "DLQ"
        assert await _columns(table) == ["id", "ingested_at"]

    async def test_insert_injection_is_not_executed(self, table, no_llm):
        job = await _run_past_the_gateway(table, {_insert_injection(): None})
        assert job["terminal_status"] == "DLQ"
        assert await _query(f"SELECT count(*) FROM {table}") == [(0,)]

    async def test_upper_case_key_fails_loudly_instead_of_storing_null(self, table):
        job = await _run_past_the_gateway(table, {"userName": "alice"})
        assert job["terminal_status"] == "DLQ"
        assert await _query(f"SELECT count(*) FROM {table}") == [(0,)]

    async def test_upper_case_table_fails_loudly(self, table):
        job = await _run_past_the_gateway(table.upper(), {"a": 1})
        assert job["status"] == "CRASHED" and "lower-case" in job["terminal_reason"]
        assert not await _exists(table)
        await _query("DELETE FROM ingestion_jobs WHERE target_table = %s", table.upper())

    @pytest.mark.parametrize("ddl", [
        "ALTER TABLE {t} ADD COLUMN meta JSONB; DROP TABLE {c}",
        "ALTER TABLE {c} ADD COLUMN meta JSONB",
        "ALTER TABLE {t} ADD COLUMN meta JSONB, DROP COLUMN note",
        "ALTER TABLE {t} ADD COLUMN meta_city TEXT, ADD COLUMN meta_zip TEXT",
        "ALTER TABLE {t} ADD COLUMN meta_x JSONB",
        "ALTER TABLE {t} ADD COLUMN meta TEXT DEFAULT pg_read_file('/etc/hostname')",
        "DROP TABLE {c}",
    ])
    async def test_hostile_llm_ddl_is_not_executed(self, table, client, canary, monkeypatch, ddl):
        monkeypatch.setattr(ddl_node_mod, "generate_nested_ddl",
                            AsyncMock(return_value=ddl.format(t=table, c=canary)))
        r = await client.post(
            "/ingest/sync", json={"table": table, "payload": {"meta": {"a": 1}}})
        assert r.json()["terminal_status"] == "DLQ"
        assert await _columns(canary) == ["id"]
        assert await _columns(table) == ["id", "ingested_at"]

    @pytest.mark.parametrize("rewrite", [
        "INSERT INTO {t} (amount) VALUES (1) RETURNING id; DROP TABLE {c}",
        "INSERT INTO {c} (id) VALUES (1) RETURNING id",
        "WITH gone AS (DELETE FROM {c} RETURNING id) INSERT INTO {t} (amount) VALUES (1) RETURNING id",
        "INSERT INTO {t} (amount) SELECT id FROM {c} RETURNING id",
        "INSERT INTO {t} (amount) VALUES ((SELECT max(id) FROM {c})) RETURNING id",
        "DROP TABLE {c}",
    ])
    async def test_hostile_healing_rewrite_is_not_executed(
        self, table, client, canary, monkeypatch, rewrite
    ):
        await _query(f"INSERT INTO {canary} VALUES (42)")
        # A CHECK violation (23514) goes to healing; 23505 / 23503 would bypass it.
        await _query(f"CREATE TABLE {table} (id BIGSERIAL PRIMARY KEY, "
                     "amount BIGINT CHECK (amount > 1000))")
        monkeypatch.setattr(llm_agent, "generate_self_heal_sql",
                            AsyncMock(return_value=rewrite.format(t=table, c=canary)))
        r = await client.post("/ingest/sync", json={"table": table, "payload": {"amount": 5}})
        assert r.json()["terminal_status"] == "DLQ"
        assert await _query(f"SELECT id FROM {canary}") == [(42,)]
        assert await _query(f"SELECT count(*) FROM {table}") == [(0,)]


# ═══════════════════════════════════════════════════════════════════════════════
# Layer B2 — execution, with validation bypassed
# ═══════════════════════════════════════════════════════════════════════════════

def _proposal(table: str, ddl: str, column: str = "extra", review: bool = False) -> DDLProposal:
    return DDLProposal(
        ddl_statement=ddl, drift_type_label="ADDITIVE_SCALAR", llm_generated=False,
        requires_human_review=review, column_name=column, target_table=table)


class TestExecutionWithoutValidation:

    @pytest.mark.parametrize("ddl", [
        "ALTER TABLE {t} ADD COLUMN extra TEXT; DROP TABLE {c}",
        "ALTER TABLE {c} ADD COLUMN extra TEXT",
        "ALTER TABLE {t} ADD COLUMN other TEXT",
        "DROP TABLE {c}",
    ])
    async def test_run_ddl_refuses(self, scratch, canary, ddl):
        async with await psycopg.AsyncConnection.connect(_PLAIN_DSN) as conn:
            with pytest.raises(DDLExecutionError, match="refused"):
                await run_ddl(_proposal(scratch, ddl.format(t=scratch, c=canary)), {}, None, conn)
        assert await _columns(canary) == ["id"]
        assert await _columns(scratch) == ["id", "note"]

    @pytest.mark.parametrize("sql", [
        "INSERT INTO {t} (note) VALUES ('x') RETURNING id; DROP TABLE {c}",
        "DROP TABLE {c}",
        "INSERT INTO schema_migration_log (table_name, ddl_statement, drift_type) "
        "VALUES ('a', 'b', 'c') RETURNING id",
    ])
    async def test_execute_insert_refuses(self, scratch, canary, sql):
        async with await psycopg.AsyncConnection.connect(_PLAIN_DSN) as conn:
            with pytest.raises(InsertExecutionError, match="refused"):
                await execute_insert(InsertStatement(sql.format(t=scratch, c=canary), []), conn)
        assert await _exists(canary)

    async def test_build_insert_refuses_names_it_cannot_use(self, scratch, db_conn):
        for bad in (scratch.upper(), f"{scratch} (note) SELECT 1 --", "ingestion_jobs", "pg_authid"):
            with pytest.raises(ValueError):
                await build_insert(bad, {"note": "x"}, db_conn)
        await _query(f"ALTER TABLE {scratch} DROP COLUMN note")      # → payload-key fallback
        with pytest.raises(ValueError, match="column name"):
            await build_insert(scratch, {_insert_injection(): None}, db_conn)

    async def test_build_insert_skips_quoted_columns(self, scratch, db_conn):
        # Made outside DriftEngine; unquoted it would name another column, or nothing.
        await _query(f'ALTER TABLE {scratch} ADD COLUMN "userName" TEXT, ADD COLUMN username TEXT')
        stmt = await build_insert(scratch, {"username": "alice"}, db_conn)
        assert stmt.sql == f"INSERT INTO {scratch} (note, username) VALUES (%s, %s) RETURNING id"
        assert stmt.bound_values == [None, "alice"]

    @pytest.mark.parametrize("name", ["Orders", "a" * 64, "analysis_sessions", "pg_authid", "x; y"])
    async def test_bootstrap_refuses(self, db_conn, name):
        with pytest.raises(ValueError):
            await bootstrap_user_table(name, db_conn)

    async def test_healing_binds_quoted_and_upper_case_columns(self, db_conn):
        stmt = await _rebuild_statement_from_sql(
            'INSERT INTO t ("note", QTY) VALUES (%s, %s) RETURNING id', "t",
            {"qty": 2, "note": "x"}, db_conn)
        assert stmt.bound_values == ["x", 2]


# ═══════════════════════════════════════════════════════════════════════════════
# Layer B3 — the database call itself
# ═══════════════════════════════════════════════════════════════════════════════

class TestSingleStatementCall:

    @pytest.mark.parametrize("params", [None, []])
    async def test_server_refuses_a_second_statement(self, canary, scratch, params):
        sql = f"ALTER TABLE {scratch} ADD COLUMN extra TEXT; DROP TABLE {canary}"
        async with await psycopg.AsyncConnection.connect(_PLAIN_DSN, autocommit=True) as conn:
            with pytest.raises(psycopg.errors.SyntaxError, match="multiple commands"):
                await execute_single(conn, sql, params)
        assert await _exists(canary)
        assert await _columns(scratch) == ["id", "note"]

    async def test_a_plain_execute_would_have_run_both(self, canary):
        """The reason execute_single exists; if this ever fails it may not be needed."""
        async with await psycopg.AsyncConnection.connect(_PLAIN_DSN, autocommit=True) as conn:
            await conn.execute(f"SELECT 1; DROP TABLE {canary}")
        assert not await _exists(canary)

    async def test_ddl_and_parameters_work(self, scratch):
        async with await psycopg.AsyncConnection.connect(_PLAIN_DSN, autocommit=True) as conn:
            await execute_single(conn, f"ALTER TABLE {scratch} ADD COLUMN extra BIGINT")
            cur = await execute_single(
                conn, f"INSERT INTO {scratch} (extra) VALUES (%s) RETURNING id", [7])
            assert await cur.fetchone() == (1,)


# ═══════════════════════════════════════════════════════════════════════════════
# Dashboard — a table name that already contains SQL
# ═══════════════════════════════════════════════════════════════════════════════

@pytest.mark.parametrize("read", [dashboard.table_schema, dashboard.table_sample])
async def test_dashboard_quotes_table_names(canary, monkeypatch, read):
    monkeypatch.setattr(dashboard.settings, "postgres_dsn", _PLAIN_DSN)
    hostile = f'{canary}"; DROP TABLE {canary}; --'
    quoted = '"' + hostile.replace('"', '""') + '"'
    await _query(f"CREATE TABLE {quoted} (id INT)")
    try:
        assert (await read("etl_test", hostile)).status_code == 200
        assert await _exists(canary)
    finally:
        await _query(f"DROP TABLE {quoted}")


# ═══════════════════════════════════════════════════════════════════════════════
# The list of system tables
# ═══════════════════════════════════════════════════════════════════════════════

def test_system_tables_match_the_ddl():
    script = Path(__file__).resolve().parents[1] / "scripts" / "bootstrap_dashboard_db.sql"
    ddl = "\n".join(step for _, step in metadata_tables._BOOTSTRAP_STEPS) + script.read_text()
    created = set(re.findall(r"CREATE TABLE IF NOT EXISTS (\w+)", ddl))
    assert created == metadata_tables.SYSTEM_TABLES


def test_check_target_table():
    check_target_table("orders")
    for bad in ("Orders", "", None, 5, "a\n", "a" * 64, "ingestion_jobs", "pg_stat"):
        with pytest.raises(ValueError):
            check_target_table(bad)


# ═══════════════════════════════════════════════════════════════════════════════
# A web page on another origin
# ═══════════════════════════════════════════════════════════════════════════════

class TestForeignWebPage:

    @pytest.mark.parametrize("host, status", [
        ("localhost:8000", 200), ("127.0.0.1:8000", 200), ("app:8000", 200),
        ("evil.example", 400), ("evil.example:8000", 400), ("localhost.evil.example", 400),
    ])
    async def test_host_header(self, client, host, status):
        """DNS rebinding: the page's own host name resolves to 127.0.0.1."""
        assert (await client.get("/openapi.json", headers={"Host": host})).status_code == status

    @pytest.mark.parametrize("headers", [
        {}, {"Content-Type": "text/plain"}, {"Content-Type": "application/x-www-form-urlencoded"}])
    async def test_analysis_needs_a_json_content_type(self, client, headers, monkeypatch):
        """Without one there is no CORS preflight, and every call costs Gemini quota."""
        monkeypatch.setattr(dashboard, "get_pool", lambda: pytest.fail("the analysis ran"))
        response = await client.post(
            "/dashboard/analysis", headers=headers,
            content=b'{"databases_in_context": [], "tables_in_context": []}')
        _assert_detail_only(response, 415)

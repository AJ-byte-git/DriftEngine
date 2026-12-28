"""
tests/test_read_api.py
──────────────────────
The CQRS read API (app/routers/read_api.py): every endpoint on the read-only pool,
pagination and filters, the two headers, bad parameters, and that the dashboard leaves
all of DriftEngine's own tables out.

Postgres: etl_test (localhost:5433).  Redis: DB 15 on localhost:6380.
"""

from __future__ import annotations

import json
from datetime import datetime, timedelta, timezone
from uuid import uuid4

import httpx
import psycopg
import psycopg_pool
import pytest

from app import cache, main
from app.config import settings
from app.db import connection as db_connection
from app.db.metadata_tables import SYSTEM_TABLES, bootstrap_metadata_tables
from app.queue.jobs import get_job
from app.routers import dashboard, read_api

from tests.test_connectivity_guard import _PLAIN_DSN

JOB_FIELDS = {
    "id", "source_id", "target_table", "status", "terminal_status", "terminal_reason",
    "enqueued_at", "started_at", "completed_at", "worker_id", "attempt", "current_node",
    "nodes", "result", "max_attempts",
}
_T0 = datetime(2026, 1, 1, tzinfo=timezone.utc)


@pytest.fixture
async def read_pool(monkeypatch):
    """Only the real read-only pool: a query on the primary pool would fail."""
    monkeypatch.setattr(settings, "postgres_dsn", _PLAIN_DSN)
    monkeypatch.setattr(settings, "replica_postgres_dsn", None)
    monkeypatch.setattr(db_connection, "primary_pool", None)
    monkeypatch.setattr(db_connection, "replica_pool", None)
    await db_connection.init_pool()
    primary, db_connection.primary_pool = db_connection.primary_pool, None
    try:
        yield
    finally:
        db_connection.primary_pool = primary
        await db_connection.close_pool()
        await cache.close_redis()


@pytest.fixture
async def client():
    transport = httpx.ASGITransport(app=main.app, raise_app_exceptions=False)
    async with httpx.AsyncClient(transport=transport, base_url="http://localhost") as c:
        yield c


async def _exec(sql: str, *params) -> list[tuple]:
    async with await psycopg.AsyncConnection.connect(_PLAIN_DSN, autocommit=True) as conn:
        cur = await conn.execute(sql, params or None)
        return await cur.fetchall() if cur.description else []


@pytest.fixture
async def seeded(read_pool):
    """A table with migrations, DLQ rows and jobs; all of it removed afterwards."""
    async with await psycopg.AsyncConnection.connect(_PLAIN_DSN) as conn:
        await bootstrap_metadata_tables(conn)
    name = f"read_{uuid4().hex[:10]}"
    await _exec(f"CREATE TABLE {name} (id BIGSERIAL PRIMARY KEY, amount BIGINT, "
                "note TEXT NOT NULL DEFAULT 'n')")
    for i, (drift_type, status, llm) in enumerate(
        [("ADDITIVE_SCALAR", "APPLIED", False), ("ADDITIVE_SCALAR", "APPLIED", False),
         ("LLM_GENERATED", "PENDING_REVIEW", True)]
    ):
        await _exec(
            "INSERT INTO schema_migration_log "
            "(applied_at, table_name, ddl_statement, drift_type, status, llm_generated) "
            "VALUES (%s, %s, %s, %s, %s, %s)",
            _T0 + timedelta(minutes=i), name, f"ddl-{i}", drift_type, status, llm)
    dlq_ids = [
        (await _exec(
            "INSERT INTO dlq_ingestion_failures (target_table, raw_payload, failure_reason, "
            "pg_error_message, pg_traceback, retry_count, last_attempted_sql, "
            "rag_context_used, resolved, failed_at) "
            "VALUES (%s, %s, %s, 'boom', 'tb', 3, 'INSERT ...', %s, %s, now() + %s) "
            "RETURNING id",
            name, json.dumps({"amount": "x", "n": i}), "MAX_RETRIES_EXCEEDED",
            json.dumps([{"content": "c"}]), i == 0, timedelta(seconds=i)))[0][0]
        for i in range(3)
    ]
    statuses = ["SUCCESS", "RUNNING", "RUNNING", "FAILED", "PENDING"]
    job_ids = [f"{name}-{i}" for i in range(len(statuses))]
    for i, (job_id, status) in enumerate(zip(job_ids, statuses)):
        done = status in ("SUCCESS", "FAILED")
        await _exec(
            "INSERT INTO ingestion_jobs (id, source_id, target_table, raw_payload, status, "
            "terminal_status, enqueued_at, completed_at, worker_id, result) "
            "VALUES (%s, 'crm', %s, '{}', %s, %s, %s, %s, %s, %s)",
            job_id, name, status, "SUCCESS" if status == "SUCCESS" else None,
            _T0 + timedelta(minutes=i), _T0 + timedelta(hours=1) if done else None,
            "worker-0" if status != "PENDING" else None,
            json.dumps({"status": "ok"}) if done else None)
    try:
        yield {"table": name, "dlq_ids": dlq_ids, "job_ids": job_ids}
    finally:
        await _exec(f"DROP TABLE IF EXISTS {name}")
        await _exec("DELETE FROM schema_migration_log WHERE table_name = %s", name)
        await _exec("DELETE FROM dlq_ingestion_failures WHERE target_table = %s", name)
        await _exec("DELETE FROM ingestion_jobs WHERE target_table = %s", name)


def _assert_replica_headers(r: httpx.Response, lag: str = "0") -> None:
    assert r.headers["X-Data-Source"] == "replica", r.text
    assert r.headers["X-Replica-Lag-Ms"] == lag


async def _get(client, url: str, code: int = 200, **params) -> dict:
    r = await client.get(url, params=params)
    assert r.status_code == code, r.text
    _assert_replica_headers(r)
    return r.json()


# ═══════════════════════════════════════════════════════════════════════════════
# The read-only pool
# ═══════════════════════════════════════════════════════════════════════════════

class TestReadOnlyPool:

    @pytest.mark.parametrize("sql", [
        "INSERT INTO ingestion_jobs (id, source_id, target_table, raw_payload, status) "
        "VALUES ('w', 'w', 'w', '{}', 'PENDING')",
        "UPDATE dlq_ingestion_failures SET resolved = TRUE",
        "CREATE TABLE read_pool_must_not_write (id INT)",
    ])
    async def test_a_write_fails(self, read_pool, sql):
        with pytest.raises(psycopg.errors.ReadOnlySqlTransaction):
            async with db_connection.get_replica_connection() as conn:
                await conn.execute(sql)

    async def test_the_snapshot_helper_is_read_only_too(self, read_pool):
        with pytest.raises(psycopg.errors.ReadOnlySqlTransaction):
            async with read_api._snapshot() as conn:
                await conn.execute("DELETE FROM ingestion_jobs WHERE id = 'none'")

    async def test_every_endpoint_answers_without_a_primary_pool(self, seeded, client):
        assert db_connection.primary_pool is None
        t, dlq_id = seeded["table"], seeded["dlq_ids"][0]
        for url in (f"/schema/{t}/history", f"/schema/{t}/columns", "/dlq", f"/dlq/{dlq_id}",
                    "/jobs", "/metrics/drift-summary"):
            await _get(client, url)

    async def test_the_router_has_exactly_these_endpoints(self):
        assert sorted(r.path for r in read_api.router.routes) == sorted([
            "/schema/{table}/history", "/schema/{table}/columns", "/dlq", "/dlq/{dlq_id}",
            "/jobs", "/metrics/drift-summary"])


# ═══════════════════════════════════════════════════════════════════════════════
# GET /jobs
# ═══════════════════════════════════════════════════════════════════════════════

class TestJobList:

    async def test_shape_and_newest_first(self, seeded, client):
        body = await _get(client, "/jobs", target_table=seeded["table"])
        assert set(body) == {"jobs", "total", "limit", "offset"}
        assert (body["total"], body["limit"], body["offset"]) == (5, 50, 0)
        assert [j["id"] for j in body["jobs"]] == seeded["job_ids"][::-1]
        for job in body["jobs"]:
            assert set(job) == JOB_FIELDS
            assert job["nodes"] == [] and job["attempt"] is None and job["current_node"] is None
            assert job["max_attempts"] == settings.job_max_attempts
        done = body["jobs"][-1]
        assert done["status"] == "SUCCESS" and done["result"] is None      # left out
        assert done["enqueued_at"] == "2026-01-01T00:00:00+00:00"

    async def test_item_is_what_get_job_returns_from_the_table(self, seeded, client):
        job_id = seeded["job_ids"][0]
        listed = (await _get(client, "/jobs", target_table=seeded["table"]))["jobs"][-1]
        job = await get_job(job_id)                      # not in Redis: the table answers
        assert job["result"] == {"status": "ok"}
        assert listed == {**job, "result": None}

    async def test_pages(self, seeded, client):
        seen = []
        for offset in (0, 2, 4):
            body = await _get(client, "/jobs", target_table=seeded["table"],
                              limit=2, offset=offset)
            assert body["total"] == 5 and body["offset"] == offset and body["limit"] == 2
            seen += [j["id"] for j in body["jobs"]]
        assert seen == seeded["job_ids"][::-1]
        past = await _get(client, "/jobs", target_table=seeded["table"], offset=50)
        assert past["jobs"] == [] and past["total"] == 5

    async def test_total_follows_the_filters(self, seeded, client):
        t = seeded["table"]
        running = await _get(client, "/jobs", status="RUNNING", target_table=t, limit=1)
        assert running["total"] == 2 and len(running["jobs"]) == 1
        assert running["jobs"][0]["status"] == "RUNNING"
        upper = await _get(client, "/jobs", target_table=t.upper())
        assert upper["total"] == 5
        assert (await _get(client, "/jobs", target_table=t, status="CRASHED"))["total"] == 0

    async def test_status_alone_and_no_filter(self, seeded, client):
        counts = dict(await _exec("SELECT status, count(*) FROM ingestion_jobs GROUP BY status"))
        assert (await _get(client, "/jobs"))["total"] == sum(counts.values())
        assert (await _get(client, "/jobs", status="RUNNING"))["total"] == counts["RUNNING"]

    async def test_hostile_filter_values_are_only_data(self, seeded, client):
        for params in ({"target_table": "x'; DROP TABLE ingestion_jobs; --"},
                       {"status": "RUNNING' OR '1'='1"}):
            r = await client.get("/jobs", params=params)
            assert r.status_code == 422
            _assert_replica_headers(r)
        assert (await _get(client, "/jobs", target_table=seeded["table"]))["total"] == 5


# ═══════════════════════════════════════════════════════════════════════════════
# Schema, DLQ, drift summary
# ═══════════════════════════════════════════════════════════════════════════════

class TestSchema:

    async def test_history(self, seeded, client):
        t = seeded["table"]
        body = await _get(client, f"/schema/{t}/history", limit=2)
        assert (body["table"], body["total"], body["limit"], body["offset"]) == (t, 3, 2, 0)
        assert [m["ddl_statement"] for m in body["history"]] == ["ddl-2", "ddl-1"]
        assert set(body["history"][0]) == {
            "id", "applied_at", "ddl_statement", "drift_type", "llm_generated",
            "semantic_note", "status", "reviewed_by"}
        rest = await _get(client, f"/schema/{t.upper()}/history", offset=2)
        assert [m["ddl_statement"] for m in rest["history"]] == ["ddl-0"]

    async def test_history_of_a_dropped_table_stays(self, seeded, client):
        await _exec(f"DROP TABLE {seeded['table']}")
        assert (await _get(client, f"/schema/{seeded['table']}/history"))["total"] == 3
        await _get(client, f"/schema/{seeded['table']}/columns", code=404)

    async def test_columns(self, seeded, client):
        t = seeded["table"]
        body = await _get(client, f"/schema/{t}/columns")
        assert body["table"] == t
        assert body["columns"][1:] == [
            {"name": "amount", "type": "bigint", "nullable": True, "default": None},
            {"name": "note", "type": "text", "nullable": False, "default": "'n'::text"},
        ]
        assert body["columns"][0]["name"] == "id"

    @pytest.mark.parametrize("what", ["history", "columns"])
    @pytest.mark.parametrize("name", [
        *sorted(SYSTEM_TABLES), "Ingestion_Jobs", "pg_authid", "PG_class", "no_such_table"])
    async def test_reserved_and_unknown_tables_are_404(self, seeded, client, what, name):
        await _get(client, f"/schema/{name}/{what}", code=404)

    @pytest.mark.parametrize("what", ["history", "columns"])
    @pytest.mark.parametrize("name", [
        "a-b", "1a", "a b", 'q"t', "a;DROP TABLE x", "x" * 64, "ünï", "a%0A", "public.x"])
    async def test_unsafe_names_are_422(self, read_pool, client, what, name):
        r = await client.get(f"/schema/{name}/{what}")
        assert r.status_code == 422, r.text
        _assert_replica_headers(r)


class TestDlq:

    async def test_list_is_newest_first_without_the_payload(self, seeded, client):
        body = await _get(client, "/dlq", limit=3)
        assert set(body) == {"entries", "total", "limit", "offset"}
        assert [e["id"] for e in body["entries"]] == seeded["dlq_ids"][::-1]
        assert set(body["entries"][0]) == {
            "id", "failed_at", "target_table", "failure_reason", "pg_error_message",
            "retry_count", "resolved"}
        assert body["total"] == (await _exec("SELECT count(*) FROM dlq_ingestion_failures"))[0][0]
        second = await _get(client, "/dlq", limit=1, offset=1)
        assert [e["id"] for e in second["entries"]] == [seeded["dlq_ids"][1]]

    async def test_one_entry(self, seeded, client):
        body = await _get(client, f"/dlq/{seeded['dlq_ids'][0]}")
        assert body["raw_payload"] == {"amount": "x", "n": 0}
        assert body["resolved"] is True and body["retry_count"] == 3
        assert body["rag_context_used"] == [{"content": "c"}]
        assert (body["pg_traceback"], body["last_attempted_sql"]) == ("tb", "INSERT ...")

    async def test_unknown_id_is_404(self, seeded, client):
        await _get(client, f"/dlq/{2**63 - 1}", code=404)


async def test_drift_summary(seeded, client):
    before = await _get(client, "/metrics/drift-summary")
    await _exec(
        "INSERT INTO schema_migration_log (table_name, ddl_statement, drift_type, "
        "llm_generated) VALUES (%s, 'ddl-3', 'TYPE_WIDENING', TRUE)", seeded["table"])
    body = await _get(client, "/metrics/drift-summary")
    assert set(body) == {"migrations", "dlq", "stale_column_candidates", "tables"}
    m, m0 = body["migrations"], before["migrations"]
    assert (m["total"] - m0["total"], m["llm_generated"] - m0["llm_generated"]) == (1, 1)
    assert m["by_drift_type"]["TYPE_WIDENING"] == m0["by_drift_type"].get("TYPE_WIDENING", 0) + 1
    assert sum(m["by_drift_type"].values()) == sum(m["by_status"].values()) == m["total"]
    assert body["dlq"]["total"] == sum(body["dlq"]["by_failure_reason"].values())
    assert body["dlq"]["total"] - body["dlq"]["unresolved"] >= 1
    newest = body["tables"][0]
    # Not the PENDING_REVIEW row: a proposal has not migrated anything.
    assert (newest["table"], newest["migrations"]) == (seeded["table"], 3)


async def test_drift_summary_does_not_count_a_rejected_proposal(seeded, client):
    async def add(table, column, drift_type, minutes):
        await _exec(
            "INSERT INTO schema_migration_log (applied_at, table_name, column_name, "
            "ddl_statement, drift_type, status) VALUES (%s, %s, %s, 'x', %s, 'ROLLED_BACK')",
            datetime.now(timezone.utc) + timedelta(minutes=minutes), table, column,
            drift_type)

    name, only_rejected = seeded["table"], f"{seeded['table']}_rejected"
    before = await _get(client, "/metrics/drift-summary")
    try:
        await add(name, "amount", "LLM_GENERATED", 2)           # rejected, never ran
        await add(only_rejected, "amount", "LLM_GENERATED", 3)
        body = await _get(client, "/metrics/drift-summary")
        tables = {t["table"]: t for t in body["tables"]}
        assert only_rejected not in tables
        assert tables.get(name) == {t["table"]: t for t in before["tables"]}.get(name)
        # The totals are of log rows; by_status tells the rejected ones apart.
        assert body["migrations"]["by_status"]["ROLLED_BACK"] == (
            before["migrations"]["by_status"].get("ROLLED_BACK", 0) + 2)

        # Rolled-back rows whose DDL had run did migrate the table.
        await add(name, None, "LLM_GENERATED", 4)               # older versions
        await add(name, "amount", "TYPE_WIDENING", 5)
        body = await _get(client, "/metrics/drift-summary")
        assert (body["tables"][0]["table"], body["tables"][0]["migrations"]) == (name, 4)
    finally:
        await _exec("DELETE FROM schema_migration_log WHERE table_name = %s", only_rejected)


# ═══════════════════════════════════════════════════════════════════════════════
# Bad parameters, headers, failures
# ═══════════════════════════════════════════════════════════════════════════════

@pytest.mark.parametrize("url", [
    "/jobs?limit=0", "/jobs?limit=201", "/jobs?limit=ten", "/jobs?offset=-1",
    f"/jobs?offset={2**31}", "/jobs?status=running", "/jobs?status=", "/jobs?target_table=",
    "/jobs?target_table=a-b", "/dlq?limit=0", "/dlq?limit=201", "/dlq?offset=-1",
    "/dlq/0", "/dlq/-1", "/dlq/abc", f"/dlq/{2**63}", "/schema/t/history?limit=201",
    "/schema/t/history?offset=-1",
])
async def test_bad_parameters_are_422_with_the_headers(read_pool, client, url):
    r = await client.get(url)
    assert r.status_code == 422, r.text
    _assert_replica_headers(r)


@pytest.mark.parametrize("name", ["pg_authid", "schema_migration_log"])
async def test_reserved_target_table_filter_is_404(read_pool, client, name):
    await _get(client, "/jobs", code=404, target_table=name)


async def test_headers_are_readable_cross_origin(read_pool, client):
    r = await client.get("/jobs?limit=1", headers={"Origin": "http://localhost:9999"})
    exposed = r.headers["access-control-expose-headers"]
    assert "X-Data-Source" in exposed and "X-Replica-Lag-Ms" in exposed
    assert r.headers["access-control-allow-origin"] == "http://localhost:9999"


async def test_measured_lag_is_reported(read_pool, client, monkeypatch):
    monkeypatch.setattr(read_api, "_LAG_SQL", "SELECT 1234.0")     # as a standby would
    r = await client.get("/jobs?limit=1")
    _assert_replica_headers(r, lag="1234")


async def test_unmeasurable_lag_does_not_fail_the_request(read_pool, client, monkeypatch):
    monkeypatch.setattr(read_api, "_LAG_SQL", "SELECT nope")
    r = await client.get("/jobs?limit=1")
    assert r.status_code == 200
    _assert_replica_headers(r, lag="-1")


async def test_unreachable_read_database_is_503(client, monkeypatch):
    monkeypatch.setattr(db_connection, "replica_pool", None)
    monkeypatch.setattr(read_api, "_REQUEST_TIMEOUT_S", 1.0)
    pool = psycopg_pool.AsyncConnectionPool(     # nothing listens on port 1
        "postgresql://x:x@localhost:1/x?connect_timeout=1",
        min_size=0, max_size=1, open=False, timeout=0.5)
    await pool.open()
    monkeypatch.setattr(db_connection, "replica_pool", pool)
    try:
        r = await client.get("/jobs")
    finally:
        await pool.close()
    assert r.status_code == 503
    assert r.json() == {"detail": "The read database is unavailable."}
    assert r.headers["Retry-After"] == "5"
    _assert_replica_headers(r, lag="-1")


async def test_the_dashboard_leaves_out_every_system_table(monkeypatch, live_pools):
    async with await psycopg.AsyncConnection.connect(_PLAIN_DSN) as conn:
        await bootstrap_metadata_tables(conn)
    user_tables = (await _exec(
        "SELECT count(*) FROM information_schema.tables WHERE table_schema = 'public' "
        "AND table_type = 'BASE TABLE' AND table_name <> ALL(%s)", list(SYSTEM_TABLES)))[0][0]
    assert json.loads((await dashboard.dashboard_stats()).body)["total_tables"] == user_tables
    listed = json.loads((await dashboard.list_tables("etl_test")).body)["tables"]
    assert not set(listed) & SYSTEM_TABLES
    with pytest.raises(Exception) as exc:
        await dashboard.table_schema("etl_test", "ingestion_jobs")
    assert exc.value.status_code == 404


@pytest.fixture
async def live_pools(monkeypatch):
    monkeypatch.setattr(settings, "postgres_dsn", _PLAIN_DSN)
    monkeypatch.setattr(db_connection, "primary_pool", None)
    monkeypatch.setattr(db_connection, "replica_pool", None)
    await db_connection.init_pool()
    try:
        yield
    finally:
        await db_connection.close_pool()

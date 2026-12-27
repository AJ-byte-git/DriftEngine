"""
tests/test_ingest_route.py
──────────────────────────
POST /ingest/sync end to end — httpx ASGITransport against the real FastAPI app, the
real queue, workers running in this event loop, and the real LangGraph graph (flat
payloads, so no LLM call; the embedding call is patched).  POST /ingest shares the
whole gateway pipeline; what differs is covered in test_jobs_api.py.

  - the 200 response shape is unchanged (every trace_* key)
  - X-Source-ID reaches the graph state
  - every gateway status code (400 / 409 / 422 / 429 / 501 / 503) from the real route
  - request idempotency: replay, concurrent duplicates, DB_UNAVAILABLE, exceptions
  - gateway rejections and replays never wait for the per-table FCFS lock

Postgres: etl_test (localhost:5433).  Redis: DB 15 on localhost:6380 (conftest);
an outage is simulated with an unreachable URL.
"""

from __future__ import annotations

import asyncio
import json
from unittest.mock import AsyncMock
from uuid import uuid4

import httpx
import pytest

from app import cache, main
from app.cache import get_redis
from app.config import settings
from app.db import connection as db_connection
from app.graph.nodes import connectivity_guard_node as guard_node_mod
from app.graph.trace import IngestResponse
from app.queue.fcfs import table_lock
from app.semantic import embeddings
from app.workers import graph_worker

from tests.conftest import MOCK_EMBED_VECTOR
from tests.test_connectivity_guard import (  # noqa: F401 — live_primary is a fixture
    _PLAIN_DSN,
    _bootstrap,
    _cleanup_table,
    live_primary,
)
from tests.test_gateway import _wait_for_safe_window

# The full 200 body, exactly as it was when /ingest was synchronous.
RESPONSE_KEYS = {
    "status", "table", "terminal_status", "terminal_reason",
    "trace_inspector", "trace_semantic", "trace_ddl", "trace_validation",
    "trace_execution", "trace_healing", "trace_memory",
}


# ═══════════════════════════════════════════════════════════════════════════════
# Fixtures
# ═══════════════════════════════════════════════════════════════════════════════

class GraphSpy:
    """Wraps the compiled graph: records every initial state, optionally delays or fails."""

    def __init__(self, real, delay: float = 0.0):
        self._real = real
        self.states: list[dict] = []
        self.delay = delay
        self.fail_with: BaseException | None = None

    @property
    def calls(self) -> int:
        return len(self.states)

    async def astream(self, state, *args, **kwargs):
        self.states.append(dict(state))
        if self.delay:
            await asyncio.sleep(self.delay)
        if self.fail_with is not None:
            raise self.fail_with
        async for item in self._real.astream(state, *args, **kwargs):
            yield item


@pytest.fixture
def spy(monkeypatch) -> GraphSpy:
    s = GraphSpy(graph_worker.compiled)
    monkeypatch.setattr(graph_worker, "compiled", s)
    return s


@pytest.fixture
def fake_embeddings(monkeypatch):
    monkeypatch.setattr(embeddings, "_embed_gemini", AsyncMock(return_value=MOCK_EMBED_VECTOR))


class Workers:
    """All worker_count workers, as tasks in the test's event loop."""

    def __init__(self) -> None:
        self._tasks: list[asyncio.Task] = []

    def start(self) -> None:
        self._tasks = [
            asyncio.create_task(graph_worker.GraphWorker(i, "test").run())
            for i in range(settings.worker_count)
        ]

    async def stop(self) -> None:
        for task in self._tasks:
            task.cancel()
        await asyncio.gather(*self._tasks, return_exceptions=True)
        self._tasks = []


@pytest.fixture
async def workers():
    w = Workers()
    w.start()
    yield w
    await w.stop()


@pytest.fixture
async def table(live_primary, fake_embeddings, workers, monkeypatch):
    monkeypatch.setattr(db_connection, "replica_pool", live_primary)
    await _bootstrap(live_primary)
    name = f"rt_{uuid4().hex[:10]}"
    try:
        yield name
    finally:
        await workers.stop()
        await _cleanup_table(name)
        await cache.close_redis()


@pytest.fixture
async def client():
    transport = httpx.ASGITransport(app=main.app, raise_app_exceptions=False)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as c:
        yield c


async def _rows(table: str) -> int:
    import psycopg  # noqa: PLC0415
    async with await psycopg.AsyncConnection.connect(_PLAIN_DSN, autocommit=True) as conn:
        cur = await conn.execute(f"SELECT count(*) FROM {table}")
        return (await cur.fetchone())[0]


def _body(table: str, **payload) -> dict:
    return {"table": table, "payload": payload or {"note": "hello", "qty": 3}}


async def _make_stream(stream: str, entries: int) -> None:
    """Queue *entries* placeholder entries (the stream and its group may exist already)."""
    await graph_worker.GraphWorker(int(stream[-1]), "test").ensure_group()
    for i in range(entries):
        await get_redis().xadd(stream, {"n": i})


async def _idem_keys() -> list[str]:
    return sorted(await get_redis().keys("idempotency:req:*"))


# ═══════════════════════════════════════════════════════════════════════════════
# 200 — the response shape is unchanged
# ═══════════════════════════════════════════════════════════════════════════════

class TestSuccessShape:

    async def test_200_shape_with_every_trace_key(self, table, client):
        r = await client.post("/ingest/sync", json=_body(table))
        assert r.status_code == 200
        body = r.json()
        assert set(body) == RESPONSE_KEYS
        assert body["status"] == "ok"
        assert body["table"] == table
        assert body["terminal_status"] == "SUCCESS"
        assert body["terminal_reason"].startswith("Inserted row id=")
        # Flat payload on a new table: bootstrap + rule-based DDL, no semantic / healing.
        assert body["trace_inspector"]["has_drift"] is True
        assert {i["column_name"] for i in body["trace_inspector"]["drift_items"]} == {"note", "qty"}
        assert body["trace_semantic"] is None
        assert sorted(p["column_name"] for p in body["trace_ddl"]) == ["note", "qty"]
        assert body["trace_validation"]["passed"] is True
        assert body["trace_execution"]["error"] is None
        assert body["trace_execution"]["sql"].startswith("INSERT INTO")
        assert body["trace_healing"] is None
        assert body["trace_memory"] == {"memory_written": True}
        assert "Idempotent-Replayed" not in r.headers
        assert (await client.get(f"/jobs/{r.headers['X-Job-ID']}")).json()["result"] == body
        assert await _rows(table) == 1

    def test_response_model_fields_are_exactly_the_old_ones(self):
        assert set(IngestResponse.model_fields) == RESPONSE_KEYS

    async def test_existing_table_no_drift(self, table, client):
        await client.post("/ingest/sync", json=_body(table))
        r = await client.post("/ingest/sync", json=_body(table))
        body = r.json()
        assert set(body) == RESPONSE_KEYS
        assert body["terminal_status"] == "SUCCESS"
        assert body["trace_inspector"]["has_drift"] is False
        assert body["trace_ddl"] is None
        assert await _rows(table) == 2

    async def test_dashboard_request_shape_is_accepted(self, table, client):
        # dashboard/src/api/client.ts: http.post('/ingest/sync', {table, payload}) with a JSON body.
        r = await client.post(
            "/ingest/sync", content=json.dumps(_body(table)),
            headers={"Content-Type": "application/json"},
        )
        assert r.status_code == 200


# ═══════════════════════════════════════════════════════════════════════════════
# source_id
# ═══════════════════════════════════════════════════════════════════════════════

class TestSourceId:

    async def test_header_reaches_graph_state(self, table, client, spy):
        r = await client.post("/ingest/sync", json=_body(table), headers={"X-Source-ID": "crm-eu"})
        assert r.status_code == 200
        assert spy.states[0]["source_id"] == "crm-eu"
        assert await get_redis().keys("ratelimit:crm-eu:*")

    async def test_body_source_id(self, table, client, spy):
        r = await client.post("/ingest/sync", json={**_body(table), "source_id": "from-body"})
        assert r.status_code == 200
        assert spy.states[0]["source_id"] == "from-body"

    async def test_header_beats_body(self, table, client, spy):
        r = await client.post(
            "/ingest/sync", json={**_body(table), "source_id": "from-body"},
            headers={"X-Source-ID": "from-header"},
        )
        assert r.status_code == 200
        assert spy.states[0]["source_id"] == "from-header"

    async def test_defaults_to_default(self, table, client, spy):
        await client.post("/ingest/sync", json=_body(table))
        assert spy.states[0]["source_id"] == "default"

    async def test_initial_state_is_otherwise_unchanged(self, table, client, spy):
        await client.post("/ingest/sync", json=_body(table))
        st = spy.states[0]
        assert st["target_table"] == table
        assert st["payload"] == {"note": "hello", "qty": 3}
        assert st["db_reachable"] is False and st["heal_attempts"] == 0
        assert st["terminal_status"] is None and st["memory_written"] is False
        assert len(st["job_id"]) == 36


# ═══════════════════════════════════════════════════════════════════════════════
# Status codes from the real route
# ═══════════════════════════════════════════════════════════════════════════════

def _assert_detail_only(r: httpx.Response, status: int) -> dict:
    assert r.status_code == status, r.text
    body = r.json()
    assert set(body) == {"detail"}
    assert isinstance(body["detail"], str) and body["detail"]
    return body


class TestRejections:

    @pytest.mark.parametrize("raw", ["{", "not json", "", '{"table": }'])
    async def test_malformed_json_is_400(self, client, spy, raw):
        r = await client.post("/ingest/sync", content=raw, headers={"Content-Type": "application/json"})
        _assert_detail_only(r, 400)
        assert spy.calls == 0

    async def test_malformed_json_is_400_even_with_a_source_header(self, client, spy):
        r = await client.post("/ingest/sync", content="{oops", headers={
            "X-Source-ID": "crm", "Content-Type": "application/json"})
        _assert_detail_only(r, 400)

    @pytest.mark.parametrize("sid", ["", "x" * 65, "has space", "a/b", "naïve"])
    async def test_invalid_header_source_id_is_400(self, table, client, spy, sid):
        r = await client.post(
            "/ingest/sync", json=_body(table), headers={"X-Source-ID": sid.encode("latin-1")}
        )
        _assert_detail_only(r, 400)
        assert "source_id" in r.json()["detail"]
        assert spy.calls == 0

    @pytest.mark.parametrize("sid", ["", "x" * 65, "a b", 5, ["a"]])
    async def test_invalid_body_source_id_is_400(self, table, client, spy, sid):
        r = await client.post("/ingest/sync", json={**_body(table), "source_id": sid})
        _assert_detail_only(r, 400)
        assert spy.calls == 0

    @pytest.mark.parametrize(
        ("body", "needle"),
        [
            ({"payload": {"a": 1}}, "'table'"),
            ({"table": "", "payload": {"a": 1}}, "'table'"),
            ({"table": "   ", "payload": {"a": 1}}, "'table'"),
            ({"table": 5, "payload": {"a": 1}}, "'table'"),
            ({"table": "bad name", "payload": {"a": 1}}, "not safe"),
            ({"table": "t; DROP TABLE x", "payload": {"a": 1}}, "not safe"),
            ({"table": "t\n", "payload": {"a": 1}}, "not safe"),
            ({"table": "t"}, "'payload'"),
            ({"table": "t", "payload": {}}, "'payload'"),
            ({"table": "t", "payload": [1, 2]}, "'payload'"),
            ({"table": "t", "payload": "text"}, "'payload'"),
            ({"table": "t", "payload": None}, "'payload'"),
            ({}, "'table'"),
        ],
    )
    async def test_invalid_table_or_payload_is_422(self, client, spy, body, needle):
        r = await client.post("/ingest/sync", json=body)
        detail = _assert_detail_only(r, 422)["detail"]
        assert needle in detail
        assert spy.calls == 0

    async def test_table_and_payload_messages_are_the_old_ones(self, client):
        r = await client.post("/ingest/sync", json={"table": "", "payload": {"a": 1}})
        assert r.json()["detail"] == "Field 'table' must be a non-empty string."
        r = await client.post("/ingest/sync", json={"table": "t", "payload": {}})
        assert r.json()["detail"] == "Field 'payload' must be a non-empty object."

    async def test_top_level_array_is_422(self, client):
        _assert_detail_only(await client.post("/ingest/sync", json=[{"table": "t"}]), 422)

    @pytest.mark.parametrize("adapter", ["nested_json", "key_value"])
    async def test_unimplemented_adapter_is_501(self, table, client, spy, monkeypatch, adapter):
        monkeypatch.setattr(settings, "source_adapters", {"stub-src": adapter})
        r = await client.post("/ingest/sync", json=_body(table), headers={"X-Source-ID": "stub-src"})
        detail = _assert_detail_only(r, 501)["detail"]
        assert adapter in detail
        assert spy.calls == 0
        # other sources keep working
        assert (await client.post("/ingest/sync", json=_body(table), headers={"X-Source-ID": "ok"})
                ).status_code == 200

    async def test_unimplemented_adapter_via_body_source_id(self, table, client, monkeypatch):
        monkeypatch.setattr(settings, "source_adapters", {"stub-src": "key_value"})
        r = await client.post("/ingest/sync", json={**_body(table), "source_id": "stub-src"})
        _assert_detail_only(r, 501)

    async def test_burst_rate_limit_is_429_with_retry_after(self, table, client, spy, monkeypatch):
        monkeypatch.setattr(settings, "rate_limit_burst", 4)    # (the limiter tests cover 20)
        await _wait_for_safe_window(10, needed_s=4.0)
        for _ in range(4):
            assert (await client.post("/ingest/sync", json=_body(table))).status_code == 200
        r = await client.post("/ingest/sync", json=_body(table))
        _assert_detail_only(r, 429)
        assert 1 <= int(r.headers["Retry-After"]) <= 10
        assert spy.calls == 4                       # the 5th never reached the graph
        assert await _rows(table) == 4
        # another source is unaffected
        assert (await client.post("/ingest/sync", json=_body(table), headers={"X-Source-ID": "b"})
                ).status_code == 200

    async def test_invalid_requests_do_not_consume_rate_limit(self, client, monkeypatch):
        monkeypatch.setattr(settings, "rate_limit_burst", 1)
        for _ in range(5):
            assert (await client.post("/ingest/sync", json={"table": "", "payload": {}})).status_code == 422
        assert await get_redis().keys("ratelimit:*") == []

    async def test_backpressure_is_503_with_retry_after_30(
        self, table, client, spy, workers, monkeypatch,
    ):
        await workers.stop()                        # leave the queue full
        monkeypatch.setattr(settings, "max_queue_depth", 3)
        await _make_stream("ingestion_jobs:worker-0", 4)
        r = await client.post("/ingest/sync", json=_body(table))
        _assert_detail_only(r, 503)
        assert r.headers["Retry-After"] == "30"
        assert spy.calls == 0

    async def test_503_clears_the_idempotency_marker(
        self, table, client, spy, workers, monkeypatch,
    ):
        await workers.stop()                        # leave the queue full
        monkeypatch.setattr(settings, "max_queue_depth", 3)
        await _make_stream("ingestion_jobs:worker-0", 4)
        h = {"X-Idempotency-Key": "k-503"}
        assert (await client.post("/ingest/sync", json=_body(table), headers=h)).status_code == 503
        assert await _idem_keys() == []
        workers.start()                             # drains the queue
        monkeypatch.setattr(settings, "max_queue_depth", 500)
        r = await client.post("/ingest/sync", json=_body(table), headers=h)
        assert r.status_code == 200 and "Idempotent-Replayed" not in r.headers
        assert spy.calls == 1

    @pytest.mark.parametrize("key", ["", "x" * 256, "naïve-key"])
    async def test_invalid_idempotency_key_is_400(self, table, client, spy, key):
        r = await client.post(
            "/ingest/sync", json=_body(table), headers={"X-Idempotency-Key": key.encode("latin-1")}
        )
        _assert_detail_only(r, 400)
        assert "X-Idempotency-Key" in r.json()["detail"]
        assert spy.calls == 0


# ═══════════════════════════════════════════════════════════════════════════════
# Request idempotency
# ═══════════════════════════════════════════════════════════════════════════════

class TestIdempotency:

    async def test_replay_returns_same_body_and_graph_runs_once(self, table, client, spy):
        h = {"X-Idempotency-Key": "k1"}
        first = await client.post("/ingest/sync", json=_body(table), headers=h)
        second = await client.post("/ingest/sync", json=_body(table), headers=h)
        third = await client.post("/ingest/sync", json=_body(table), headers=h)
        assert first.status_code == second.status_code == third.status_code == 200
        assert "Idempotent-Replayed" not in first.headers
        assert second.headers["Idempotent-Replayed"] == "true"
        assert third.headers["Idempotent-Replayed"] == "true"
        assert second.json() == first.json() == third.json()
        assert set(second.json()) == RESPONSE_KEYS
        # A replay is about the first job, and says so.
        assert first.headers["X-Job-ID"] == second.headers["X-Job-ID"] == third.headers["X-Job-ID"]
        assert spy.calls == 1
        assert await _rows(table) == 1                 # inserted once

    async def test_without_a_key_nothing_is_deduplicated(self, table, client, spy):
        await client.post("/ingest/sync", json=_body(table))
        await client.post("/ingest/sync", json=_body(table))
        assert spy.calls == 2 and await _rows(table) == 2
        assert await _idem_keys() == []

    async def test_stored_under_a_source_scoped_key(self, table, client):
        await client.post("/ingest/sync", json=_body(table),
                          headers={"X-Idempotency-Key": "k1", "X-Source-ID": "crm"})
        assert await _idem_keys() == ["idempotency:req:crm:k1"]

    async def test_same_key_different_body_is_422(self, table, client, spy):
        h = {"X-Idempotency-Key": "k1"}
        assert (await client.post("/ingest/sync", json=_body(table, a=1), headers=h)).status_code == 200
        r = await client.post("/ingest/sync", json=_body(table, a=2), headers=h)
        _assert_detail_only(r, 422)
        assert "different request" in r.json()["detail"]
        r = await client.post("/ingest/sync", json=_body(table + "x", a=1), headers=h)   # other table
        assert r.status_code == 422
        assert spy.calls == 1

    async def test_key_is_scoped_by_source(self, table, client, spy):
        h = {"X-Idempotency-Key": "shared"}
        a = await client.post("/ingest/sync", json=_body(table), headers={**h, "X-Source-ID": "a"})
        b = await client.post("/ingest/sync", json=_body(table), headers={**h, "X-Source-ID": "b"})
        assert a.status_code == b.status_code == 200
        assert "Idempotent-Replayed" not in b.headers
        assert spy.calls == 2 and await _rows(table) == 2

    async def test_concurrent_duplicates_share_one_job(self, table, client, spy):
        spy.delay = 0.4                    # keep the first request in flight
        h = {"X-Idempotency-Key": "k-conc"}
        first = asyncio.ensure_future(client.post("/ingest/sync", json=_body(table), headers=h))
        while not spy.calls:
            await asyncio.sleep(0.02)
        dup = await client.post("/ingest/sync", json=_body(table), headers=h)
        first = await first
        assert first.status_code == dup.status_code == 200
        assert "Idempotent-Replayed" not in first.headers
        assert dup.headers["Idempotent-Replayed"] == "true"
        assert dup.json() == first.json()
        assert spy.calls == 1 and await _rows(table) == 1

    async def test_duplicate_during_the_enqueue_window_is_409(self, table, client, spy, monkeypatch):
        entered, go_on = asyncio.Event(), asyncio.Event()

        async def slow_backpressure():
            entered.set()
            await go_on.wait()

        monkeypatch.setattr(main, "check_backpressure", slow_backpressure)
        h = {"X-Idempotency-Key": "k-win"}
        first = asyncio.ensure_future(client.post("/ingest/sync", json=_body(table), headers=h))
        await entered.wait()
        r = await client.post("/ingest/sync", json=_body(table), headers=h)
        _assert_detail_only(r, 409)
        assert r.headers["Retry-After"] == "1"
        go_on.set()
        assert (await first).status_code == 200
        assert spy.calls == 1

    async def test_db_unavailable_retries_inside_the_job(self, table, client, spy, monkeypatch):
        monkeypatch.setattr(settings, "job_requeue_delay_s", 0.05)
        monkeypatch.setattr(graph_worker, "_READ_BLOCK_MS", 50)
        monkeypatch.setattr(
            guard_node_mod, "check_primary", AsyncMock(side_effect=[False, True]))
        r = await client.post("/ingest/sync", json=_body(table))
        assert r.status_code == 200 and r.json()["terminal_status"] == "SUCCESS"
        assert spy.calls == 2 and await _rows(table) == 1

    async def test_db_unavailable_result_can_be_retried_with_the_same_key(
        self, table, client, spy, monkeypatch,
    ):
        monkeypatch.setattr(settings, "job_requeue_delay_s", 0.05)
        monkeypatch.setattr(graph_worker, "_READ_BLOCK_MS", 50)
        guard = AsyncMock(side_effect=[False, False, False, True])
        monkeypatch.setattr(guard_node_mod, "check_primary", guard)
        h = {"X-Idempotency-Key": "k-down"}
        first = await client.post("/ingest/sync", json=_body(table), headers=h)
        assert first.status_code == 200
        assert first.json()["terminal_status"] == "DB_UNAVAILABLE"
        assert set(first.json()) == RESPONSE_KEYS
        second = await client.post("/ingest/sync", json=_body(table), headers=h)
        assert second.status_code == 200
        assert "Idempotent-Replayed" not in second.headers      # a new job
        assert second.json()["terminal_status"] == "SUCCESS"
        assert await _rows(table) == 1
        third = await client.post("/ingest/sync", json=_body(table), headers=h)
        assert third.headers["Idempotent-Replayed"] == "true"
        assert third.json() == second.json()
        assert guard.await_count == 4

    async def test_other_terminal_statuses_are_stored(self, table, client, spy, monkeypatch):
        """DLQ / PENDING_REVIEW are final outcomes of this payload: replayed, not re-run."""
        from app.graph.nodes import ddl_node as ddl_node_mod  # noqa: PLC0415
        from app.agent.rule_engine import DDLProposal  # noqa: PLC0415
        bad = DDLProposal(
            ddl_statement=f"DROP TABLE {table}", drift_type_label="ADDITIVE_SCALAR",
            llm_generated=False, requires_human_review=False, rag_context_used=[],
            column_name="note", target_table=table,
        )
        monkeypatch.setattr(ddl_node_mod, "generate_rule_based_ddl", lambda t, i, o: bad)
        h = {"X-Idempotency-Key": "k-pr"}
        first = await client.post("/ingest/sync", json=_body(table), headers=h)
        assert first.json()["terminal_status"] == "PENDING_REVIEW"
        second = await client.post("/ingest/sync", json=_body(table), headers=h)
        assert second.headers["Idempotent-Replayed"] == "true"
        assert second.json() == first.json()
        assert spy.calls == 1

    async def test_graph_exception_is_500_and_can_be_retried(self, table, client, spy):
        spy.fail_with = RuntimeError("graph blew up")
        h = {"X-Idempotency-Key": "k-boom"}
        r = await client.post("/ingest/sync", json=_body(table), headers=h)
        assert r.status_code == 500
        assert set(r.json()) == {"detail", "job_id"} and "graph blew up" in r.json()["detail"]
        assert r.headers["X-Job-ID"] == r.json()["job_id"]
        spy.fail_with = None
        r = await client.post("/ingest/sync", json=_body(table), headers=h)
        assert r.status_code == 200 and "Idempotent-Replayed" not in r.headers
        assert spy.calls == 2 and await _rows(table) == 1

    async def test_cancelled_request_leaves_the_job_running(self, table, client, spy):
        """The client gave up; the job did not.  A retry gets that job's result."""
        spy.delay = 0.5
        h = {"X-Idempotency-Key": "k-cancel"}
        task = asyncio.ensure_future(client.post("/ingest/sync", json=_body(table), headers=h))
        while not spy.calls:
            await asyncio.sleep(0.02)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        r = await client.post("/ingest/sync", json=_body(table), headers=h)
        assert r.status_code == 200 and r.headers["Idempotent-Replayed"] == "true"
        assert spy.calls == 1 and await _rows(table) == 1

    async def test_cancelled_before_enqueue_clears_the_marker(self, table, client, spy, monkeypatch):
        async def hang():
            await asyncio.sleep(60)

        monkeypatch.setattr(main, "check_backpressure", hang)
        task = asyncio.ensure_future(
            client.post("/ingest/sync", json=_body(table), headers={"X-Idempotency-Key": "k-c2"}))
        while not await _idem_keys():
            await asyncio.sleep(0.02)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        assert await _idem_keys() == [] and spy.calls == 0


# ═══════════════════════════════════════════════════════════════════════════════
# Ordering — the gateway never waits for the FCFS lock — and Redis outages
# ═══════════════════════════════════════════════════════════════════════════════

class TestPipelineOrder:

    async def test_gateway_rejections_never_wait_for_the_table_lock(
        self, table, client, spy, workers, monkeypatch,
    ):
        await workers.stop()
        async with table_lock(table):                       # FCFS lock held by someone else
            # 422, 400, 501 (normalize)
            r = await asyncio.wait_for(client.post("/ingest/sync", json={"table": table}), 2)
            assert r.status_code == 422
            r = await asyncio.wait_for(client.post(
                "/ingest/sync", content="{", headers={"Content-Type": "application/json"}), 2)
            assert r.status_code == 400
            monkeypatch.setattr(settings, "source_adapters", {"s": "key_value"})
            r = await asyncio.wait_for(
                client.post("/ingest/sync", json=_body(table), headers={"X-Source-ID": "s"}), 2)
            assert r.status_code == 501
            # 429 (rate limit)
            monkeypatch.setattr(settings, "rate_limit_burst", 0)
            r = await asyncio.wait_for(client.post("/ingest/sync", json=_body(table)), 2)
            assert r.status_code == 429
            monkeypatch.setattr(settings, "rate_limit_burst", 20)
            # 503 (backpressure)
            monkeypatch.setattr(settings, "max_queue_depth", 1)
            await _make_stream("ingestion_jobs:worker-0", 3)
            r = await asyncio.wait_for(client.post("/ingest/sync", json=_body(table)), 2)
            assert r.status_code == 503
            monkeypatch.setattr(settings, "max_queue_depth", 500)
        assert spy.calls == 0

    async def test_replay_never_waits_for_the_table_lock(self, table, client, spy):
        h = {"X-Idempotency-Key": "k-lock"}
        done = await client.post("/ingest/sync", json=_body(table), headers=h)
        assert done.status_code == 200
        async with table_lock(table):
            r = await asyncio.wait_for(client.post("/ingest/sync", json=_body(table), headers=h), 2)
            assert r.status_code == 200 and r.headers["Idempotent-Replayed"] == "true"
            # A new job waits for the lock, in the worker.
            blocked = asyncio.ensure_future(client.post("/ingest/sync", json=_body(table)))
            await asyncio.sleep(0.3)
            assert not blocked.done() and spy.calls == 1
        assert (await asyncio.wait_for(blocked, 30)).status_code == 200

    async def test_without_redis_the_request_is_rejected(self, table, client, spy, workers, monkeypatch):
        """The gateway checks fail open; enqueueing does not."""
        await workers.stop()
        monkeypatch.setattr(settings, "redis_url", "redis://localhost:1/0")
        cache._client = None
        r = await client.post("/ingest/sync", json=_body(table), headers={"X-Idempotency-Key": "k"})
        assert r.status_code == 503
        assert set(r.json()) == {"detail", "job_id"}
        assert r.headers["Retry-After"] == "5"
        assert spy.calls == 0


# ═══════════════════════════════════════════════════════════════════════════════
# OpenAPI
# ═══════════════════════════════════════════════════════════════════════════════

class TestOpenAPI:

    @pytest.mark.parametrize(("path", "ok", "extra"), [
        ("/ingest", "202", set()), ("/ingest/sync", "200", {"500", "504"})])
    async def test_ingest_documents_headers_and_every_status_code(self, client, path, ok, extra):
        schema = (await client.get("/openapi.json")).json()
        op = schema["paths"][path]["post"]
        params = {p["name"]: p for p in op["parameters"]}
        assert {"X-Source-ID", "X-Idempotency-Key"} <= set(params)
        assert all(p["in"] == "header" and p["required"] is False for p in params.values())
        assert all(p.get("description") for p in params.values())
        assert {ok, "400", "409", "415", "422", "429", "501", "503"} | extra == set(op["responses"])
        for code in ("409", "429", "503"):
            assert "Retry-After" in op["responses"][code]["headers"]
        assert "Idempotent-Replayed" in op["responses"][ok]["headers"]
        body_schema = op["requestBody"]["content"]["application/json"]["schema"]
        assert {"table", "payload"} <= set(body_schema["properties"])
        assert "X-Idempotency-Key" in op["description"]

    async def test_health_and_dashboard_routes_unchanged(self, client):
        assert (await client.get("/health")).json() == {"status": "ok"}
        schema = (await client.get("/openapi.json")).json()
        assert "/health" in schema["paths"]
        assert any(p.startswith("/dashboard/") for p in schema["paths"])


# ═══════════════════════════════════════════════════════════════════════════════
# CORS — the gateway headers are exposed to the browser (H1)
# ═══════════════════════════════════════════════════════════════════════════════

ORIGIN = "http://localhost:9999"


def _exposed(r: httpx.Response) -> set[str]:
    raw = r.headers.get("access-control-expose-headers", "")
    return {h.strip().lower() for h in raw.split(",") if h.strip()}


class TestCorsExposesGatewayHeaders:

    async def test_429_exposes_retry_after_and_idempotent_replayed(
        self, table, client, monkeypatch,
    ):
        monkeypatch.setattr(settings, "rate_limit_burst", 1)
        await _wait_for_safe_window(10, needed_s=2.0)
        h = {"Origin": ORIGIN}
        assert (await client.post("/ingest/sync", json=_body(table), headers=h)).status_code == 200
        r = await client.post("/ingest/sync", json=_body(table), headers=h)
        assert r.status_code == 429
        assert int(r.headers["Retry-After"]) >= 1
        assert {"retry-after", "idempotent-replayed"} <= _exposed(r)
        assert r.headers["access-control-allow-origin"] == ORIGIN
        assert r.headers["access-control-allow-credentials"] == "true"

    async def test_idempotent_replay_exposes_the_gateway_headers(self, table, client):
        h = {"Origin": ORIGIN, "X-Idempotency-Key": "cors-k1"}
        first = await client.post("/ingest/sync", json=_body(table), headers=h)
        replay = await client.post("/ingest/sync", json=_body(table), headers=h)
        assert first.status_code == replay.status_code == 200
        assert "Idempotent-Replayed" not in first.headers
        assert replay.headers["Idempotent-Replayed"] == "true"
        assert {"retry-after", "idempotent-replayed"} <= _exposed(first)
        assert {"retry-after", "idempotent-replayed"} <= _exposed(replay)

    async def test_other_cors_settings_are_unchanged(self, client):
        ok = await client.get("/health", headers={"Origin": ORIGIN})
        assert ok.headers["access-control-allow-origin"] == ORIGIN
        assert ok.headers["access-control-allow-credentials"] == "true"
        other = await client.get("/health", headers={"Origin": "http://evil.example"})
        assert "access-control-allow-origin" not in other.headers
        pre = await client.options(
            "/ingest",
            headers={"Origin": ORIGIN, "Access-Control-Request-Method": "POST",
                     "Access-Control-Request-Headers": "x-idempotency-key"},
        )
        assert pre.status_code == 200
        assert set(pre.headers["access-control-allow-methods"].replace(" ", "").split(",")) == {
            "GET", "POST", "PATCH"}

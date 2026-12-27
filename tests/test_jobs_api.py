"""
tests/test_jobs_api.py
──────────────────────
Extended-architecture Phase 3: POST /ingest (202), GET /jobs/{id}, /jobs/{id}/result,
/queue/depth, the /ingest/sync timeout, and idempotency across the two ingest routes.

Same setup as test_ingest_route.py (real app, queue, workers and graph).
"""

from __future__ import annotations

import asyncio
from uuid import uuid4

import pytest

from app import cache
from app.cache import get_redis
from app.config import settings
from app.db import connection as db_connection
from app.queue import jobs
from app.workers import graph_worker

from tests.test_connectivity_guard import dead_primary, live_primary  # noqa: F401 — fixtures
from tests.test_ingest_route import (  # noqa: F401 — fixtures
    RESPONSE_KEYS,
    _assert_detail_only,
    _body,
    _idem_keys,
    _make_stream,
    _rows,
    client,
    fake_embeddings,
    spy,
    table,
    workers,
)

JOB_KEYS = {
    "id", "source_id", "target_table", "status", "terminal_status", "terminal_reason",
    "enqueued_at", "started_at", "completed_at", "worker_id", "attempt", "current_node",
    "nodes", "result", "max_attempts",
}
BOTH = pytest.mark.parametrize("route", ["/ingest", "/ingest/sync"])


async def _finished(client, job_id: str) -> dict:
    for _ in range(500):
        job = (await client.get(f"/jobs/{job_id}")).json()
        if job["status"] not in ("PENDING", "RUNNING"):
            return job
        await asyncio.sleep(0.02)
    raise AssertionError(f"job did not finish: {job}")


class TestAsyncIngest:

    async def test_202_then_poll_then_result(self, table, client, spy):
        spy.delay = 0.3
        r = await client.post("/ingest", json=_body(table), headers={"X-Source-ID": "crm"})
        assert r.status_code == 202
        assert set(r.json()) == {"job_id", "status"} and r.json()["status"] == "PENDING"
        assert "Idempotent-Replayed" not in r.headers
        job_id = r.json()["job_id"]

        early = (await client.get(f"/jobs/{job_id}")).json()
        assert set(early) == JOB_KEYS
        assert early["status"] in ("PENDING", "RUNNING") and early["result"] is None
        not_yet = await client.get(f"/jobs/{job_id}/result")
        _assert_detail_only(not_yet, 409)
        assert not_yet.headers["Retry-After"] == "1"

        job = await _finished(client, job_id)
        assert set(job) == JOB_KEYS
        assert (job["id"], job["source_id"], job["target_table"]) == (job_id, "crm", table)
        assert (job["status"], job["terminal_status"], job["attempt"]) == ("SUCCESS", "SUCCESS", 1)
        result = await client.get(f"/jobs/{job_id}/result")
        assert result.status_code == 200 and set(result.json()) == RESPONSE_KEYS
        assert result.json() == job["result"]
        assert result.json()["terminal_reason"] == job["terminal_reason"]
        assert spy.states[0]["job_id"] == job_id and await _rows(table) == 1

    @pytest.mark.parametrize(("body", "code"), [
        ("{", 400), ('{"table": "t"}', 422), ('{"table": "t; x", "payload": {"a": 1}}', 422)])
    async def test_gateway_rejections_apply(self, client, body, code):
        _assert_detail_only(await client.post(
            "/ingest", content=body, headers={"Content-Type": "application/json"}), code)

    async def test_backpressure_and_rate_limit_apply(self, table, client, workers, monkeypatch):
        await workers.stop()
        monkeypatch.setattr(settings, "max_queue_depth", 1)
        await _make_stream("ingestion_jobs:worker-0", 2)
        _assert_detail_only(await client.post("/ingest", json=_body(table)), 503)
        monkeypatch.setattr(settings, "rate_limit_burst", 0)
        _assert_detail_only(await client.post("/ingest", json=_body(table)), 429)


class TestSyncTimeout:

    async def test_504_carries_the_job_id_and_the_job_finishes(self, table, client, spy, monkeypatch):
        monkeypatch.setattr(settings, "ingest_sync_timeout_s", 0.2)
        spy.delay = 0.6
        r = await client.post("/ingest/sync", json=_body(table))
        assert r.status_code == 504
        assert r.headers["X-Job-ID"] == r.json()["job_id"]
        assert set(r.json()) == {"detail", "job_id"} and r.json()["job_id"] in r.json()["detail"]
        assert (await _finished(client, r.json()["job_id"]))["status"] == "SUCCESS"
        assert await _rows(table) == 1


class TestIdempotencyAcrossRoutes:

    async def test_async_replay_returns_the_same_job(self, table, client, spy):
        h = {"X-Idempotency-Key": "k"}
        first = await client.post("/ingest", json=_body(table), headers=h)
        dup = await client.post("/ingest", json=_body(table), headers=h)
        assert dup.status_code == 202 and dup.headers["Idempotent-Replayed"] == "true"
        assert dup.json()["job_id"] == first.json()["job_id"]
        await _finished(client, first.json()["job_id"])
        late = await client.post("/ingest", json=_body(table), headers=h)
        assert late.json() == {"job_id": first.json()["job_id"], "status": "SUCCESS"}
        assert spy.calls == 1 and await _rows(table) == 1

    async def test_each_route_answers_in_its_own_shape(self, table, client, spy):
        h = {"X-Idempotency-Key": "k"}
        accepted = await client.post("/ingest", json=_body(table), headers=h)
        sync = await client.post("/ingest/sync", json=_body(table), headers=h)
        assert sync.status_code == 200 and set(sync.json()) == RESPONSE_KEYS
        assert sync.headers["Idempotent-Replayed"] == "true"

        h = {"X-Idempotency-Key": "k2"}
        await client.post("/ingest/sync", json=_body(table), headers=h)
        replay = await client.post("/ingest", json=_body(table), headers=h)
        assert replay.status_code == 202 and set(replay.json()) == {"job_id", "status"}
        assert replay.json()["job_id"] != accepted.json()["job_id"]
        assert spy.calls == 2 and await _rows(table) == 2

    @BOTH
    async def test_different_body_is_422_on_either_route(self, table, client, route):
        h = {"X-Idempotency-Key": "k"}
        await client.post("/ingest", json=_body(table, a=1), headers=h)
        _assert_detail_only(await client.post(route, json=_body(table, a=2), headers=h), 422)


class TestEnqueueFailure:

    @BOTH
    async def test_redis_down_is_503_never_a_silent_accept(
        self, table, client, spy, workers, monkeypatch, route,
    ):
        await workers.stop()
        monkeypatch.setattr(settings, "redis_url", "redis://localhost:1/0")
        cache._client = None
        r = await client.post(route, json=_body(table))
        assert r.status_code == 503
        assert set(r.json()) == {"detail", "job_id"} and r.headers["Retry-After"] == "5"
        assert spy.calls == 0

    @BOTH
    async def test_only_the_enqueue_fails(self, table, client, spy, monkeypatch, route):
        """Redis dies between the gateway checks and the enqueue: the key is freed."""
        good = jobs._ENQUEUE_LUA
        monkeypatch.setattr(jobs, "_ENQUEUE_LUA", "return redis.call('NOSUCHCOMMAND')")
        h = {"X-Idempotency-Key": "k"}
        assert (await client.post(route, json=_body(table), headers=h)).status_code == 503
        assert await _idem_keys() == []
        monkeypatch.setattr(jobs, "_ENQUEUE_LUA", good)
        r = await client.post(route, json=_body(table), headers=h)
        assert r.status_code in (200, 202) and "Idempotent-Replayed" not in r.headers

    async def test_a_lost_reply_does_not_enqueue_twice(self, table, client, spy, monkeypatch):
        """Redis ran the script but the answer was lost: the retry is a no-op."""
        real, calls = asyncio.wait_for, []

        async def lose_first_reply(aw, timeout=None):
            result = await real(aw, timeout)
            if result == "OK" and not calls:
                calls.append(1)
                raise asyncio.TimeoutError
            return result

        monkeypatch.setattr(jobs.asyncio, "wait_for", lose_first_reply)
        r = await client.post("/ingest", json=_body(table))
        monkeypatch.setattr(jobs.asyncio, "wait_for", real)
        assert r.status_code == 202 and calls == [1]
        await _finished(client, r.json()["job_id"])
        assert spy.calls == 1 and await _rows(table) == 1


class TestReadJobs:

    @pytest.mark.parametrize("job_id", [str(uuid4()), "nope", "x" * 65, "a%00b", "*"])
    async def test_unknown_job_is_404(self, table, client, job_id):
        for path in (f"/jobs/{job_id}", f"/jobs/{job_id}/result"):
            _assert_detail_only(await client.get(path), 404)

    async def test_falls_back_to_the_table_when_redis_forgot(self, table, client):
        job_id = (await client.post("/ingest", json=_body(table))).json()["job_id"]
        before = await _finished(client, job_id)
        for _ in range(100):                                    # let the row catch up
            if not await get_redis().xlen(f"ingestion_jobs:{before['worker_id']}"):
                break
            await asyncio.sleep(0.02)
        await get_redis().delete(*await get_redis().keys(f"job:{job_id}:*"))
        after = (await client.get(f"/jobs/{job_id}")).json()
        assert set(after) == JOB_KEYS
        assert after["attempt"] is None and after["nodes"] == []
        same = JOB_KEYS - {"attempt", "nodes"}
        assert {k: after[k] for k in same} == {k: before[k] for k in same}
        assert (await client.get(f"/jobs/{job_id}/result")).json() == before["result"]

    async def test_503_when_neither_store_answers(self, table, client, workers, dead_primary, monkeypatch):
        await workers.stop()
        monkeypatch.setattr(jobs, "_ROW_FETCH_TIMEOUT_S", 0.2)
        monkeypatch.setattr(db_connection, "replica_pool", dead_primary)
        monkeypatch.setattr(settings, "redis_url", "redis://localhost:1/0")
        cache._client = None
        r = await client.get(f"/jobs/{uuid4()}")
        _assert_detail_only(r, 503)
        _assert_detail_only(await client.get("/queue/depth"), 503)


class TestQueueDepth:

    async def test_shape_and_totals(self, table, client, workers):
        await workers.stop()
        await _make_stream("ingestion_jobs:worker-1", 3)
        await get_redis().xreadgroup(
            graph_worker.CONSUMER_GROUP, "worker-1", {"ingestion_jobs:worker-1": ">"}, count=1)
        await get_redis().zadd("ingestion_jobs:worker-2:delayed", {"x": 1})
        body = (await client.get("/queue/depth")).json()
        assert (body["depth"], body["delayed"], body["max_queue_depth"]) == (3, 1, 500)
        assert body["workers"][1] == {
            "worker_id": "worker-1", "lag": 2, "pending": 1, "depth": 3, "delayed": 0}
        assert [w["worker_id"] for w in body["workers"]] == [f"worker-{i}" for i in range(4)]

"""
tests/test_workers.py
─────────────────────
Extended-architecture Phase 3: stream assignment, GraphWorker, WorkerManager.

Real Redis (DB 15) and Postgres (etl_test).  A "crash" is what a dead process leaves
behind: an entry that was delivered and never acknowledged.  Tests about recovery
timing use a scripted graph (``FakeGraph``); tests about writes use the real one with
the embedding call patched.  Job rows are removed with their table's data.
"""

from __future__ import annotations

import asyncio
import json
import subprocess
import sys
import time
from unittest.mock import AsyncMock
from uuid import uuid4

import psycopg
import pytest
from psycopg.rows import dict_row
from redis.exceptions import ConnectionError as RedisConnectionError

from app import cache
from app.cache import get_redis
from app.config import settings
from app.db import connection as db_connection
from app.db import job_writes
from app.gateway.backpressure import get_queue_depth, get_queue_stats
from app.graph.nodes import connectivity_guard_node as guard_node_mod
from app.graph.nodes import memory_node as memory_node_mod
from app.queue.jobs import enqueue_job, get_job, wait_for_job
from app.queue.streams import CONSUMER_GROUP, assign_worker, worker_stream_name
from app.semantic import embeddings
from app.workers import graph_worker, worker_manager
from app.workers.graph_worker import GraphWorker, LeaseLost
from app.workers.worker_manager import WorkerManager

from tests.conftest import MOCK_EMBED_VECTOR
from tests.test_connectivity_guard import (  # noqa: F401 — fixtures
    _PLAIN_DSN,
    _bootstrap,
    _cleanup_table,
    dead_primary,
    live_primary,
)


# ═══════════════════════════════════════════════════════════════════════════════
# Helpers
# ═══════════════════════════════════════════════════════════════════════════════

class FakeGraph:
    """Stands in for the compiled graph: runs *nodes*, then ends with *outcome*."""

    def __init__(self, nodes=("connectivity_guard", "inspector", "execution", "memory"),
                 outcome="SUCCESS", seconds=0.0):
        self.nodes, self.outcome, self.seconds = nodes, outcome, seconds
        self.runs: list[str] = []            # job ids, in start order
        self.active = 0
        self.max_active = 0
        self.gate: asyncio.Event | None = None   # when set, "execution" waits for it
        self.fail_with: Exception | None = None

    async def astream(self, state, stream_mode):
        assert stream_mode == ["debug", "values"]
        self.runs.append(state["job_id"])
        self.active += 1
        self.max_active = max(self.max_active, self.active)
        try:
            yield "values", dict(state)
            for node in self.nodes:
                yield "debug", {"type": "task", "payload": {"name": node}}
                if node == "execution":
                    if self.gate is not None:
                        await self.gate.wait()
                    if self.fail_with is not None:
                        raise self.fail_with
                    await asyncio.sleep(self.seconds)
                yield "debug", {"type": "task_result", "payload": {"name": node}}
            yield "values", {**state, "terminal_status": self.outcome, "terminal_reason": "scripted"}
        finally:
            self.active -= 1


@pytest.fixture
def fake_graph(monkeypatch) -> FakeGraph:
    graph = FakeGraph()
    monkeypatch.setattr(graph_worker, "compiled", graph)
    return graph


@pytest.fixture
async def table(live_primary, monkeypatch):
    monkeypatch.setattr(db_connection, "replica_pool", live_primary)
    monkeypatch.setattr(embeddings, "_embed_gemini", AsyncMock(return_value=MOCK_EMBED_VECTOR))
    await _bootstrap(live_primary)
    name = f"wk_{uuid4().hex[:10]}"
    try:
        yield name
    finally:
        await _cleanup_table(name)
        await cache.close_redis()


@pytest.fixture
def fast(monkeypatch):
    """Short recovery timings.  heartbeat < reclaim idle / 4, as in production."""
    monkeypatch.setattr(settings, "job_reclaim_idle_s", 0.4)
    monkeypatch.setattr(settings, "worker_heartbeat_s", 0.08)
    monkeypatch.setattr(settings, "job_requeue_delay_s", 0.3)
    monkeypatch.setattr(graph_worker, "_READ_BLOCK_MS", 50)


def _worker(table: str, owner: str = "test") -> GraphWorker:
    return GraphWorker(assign_worker(table), owner)


async def _enqueue(table: str, payload: dict | None = None) -> str:
    job_id = str(uuid4())
    await enqueue_job(job_id, "src", table, payload or {"note": "hello"})
    return job_id


async def _crash_after_delivery(table: str) -> str:
    """Deliver the next entry to the worker's consumer and "die"."""
    stream = worker_stream_name(assign_worker(table))
    reply = await get_redis().xreadgroup(
        CONSUMER_GROUP, stream.split(":")[1], {stream: ">"}, count=1)
    return reply[0][1][0][0]


async def _query(sql: str, *params) -> list[dict]:
    async with await psycopg.AsyncConnection.connect(
        _PLAIN_DSN, autocommit=True, row_factory=dict_row
    ) as conn:
        return await (await conn.execute(sql, params)).fetchall()


async def _execute(*statements: str) -> None:
    async with await psycopg.AsyncConnection.connect(_PLAIN_DSN, autocommit=True) as conn:
        for statement in statements:
            await conn.execute(statement)


async def _row(job_id: str) -> dict | None:
    rows = await _query("SELECT * FROM ingestion_jobs WHERE id = %s", job_id)
    return rows[0] if rows else None


async def _count(table: str) -> int:
    return (await _query(f"SELECT count(*) AS n FROM {table}"))[0]["n"]


async def _pending(table: str) -> list[dict]:
    return await get_redis().xpending_range(
        worker_stream_name(assign_worker(table)), CONSUMER_GROUP, "-", "+", 10)


async def _until(predicate, timeout: float = 5.0):
    deadline = time.monotonic() + timeout
    while True:
        value = await predicate()
        if value:
            return value
        assert time.monotonic() < deadline, "condition not reached in time"
        await asyncio.sleep(0.02)


def _no_backoff(real_sleep):
    async def sleep(seconds, *args):
        await real_sleep(0 if seconds >= 0.2 else seconds, *args)
    return sleep


class _running:
    """Run a worker (or manager) in the background; cancel it on exit."""

    def __init__(self, coro):
        self._coro = coro

    async def __aenter__(self) -> asyncio.Task:
        self.task = asyncio.create_task(self._coro)
        return self.task

    async def __aexit__(self, *exc):
        self.task.cancel()
        await asyncio.gather(self.task, return_exceptions=True)


# ═══════════════════════════════════════════════════════════════════════════════
# Stream assignment and enqueue
# ═══════════════════════════════════════════════════════════════════════════════

class TestAssignment:

    def test_is_stable_across_processes(self):
        # Literal values: a change here would re-map tables under a running system.
        assert [assign_worker(t, 4) for t in ("orders", "customers", "tenants")] == [3, 0, 1]
        code = "from app.queue.streams import assign_worker as a; print([a(f't{i}', 4) for i in range(50)])"
        out = subprocess.run([sys.executable, "-W", "ignore", "-c", code],
                             capture_output=True, text=True, check=True).stdout
        assert json.loads(out) == [assign_worker(f"t{i}", 4) for i in range(50)]

    def test_uses_every_worker_and_stays_in_range(self):
        assert {assign_worker(f"table_{i}", 4) for i in range(200)} == {0, 1, 2, 3}

    def test_follows_the_configured_count(self, monkeypatch):
        monkeypatch.setattr(settings, "worker_count", 1)
        assert {assign_worker(f"table_{i}") for i in range(20)} == {0}

    async def test_jobs_of_one_table_share_one_stream_with_the_group(self, table):
        ids = [await _enqueue(table, {"n": i}) for i in range(3)]
        stream = worker_stream_name(assign_worker(table))
        entries = await get_redis().xrange(stream)
        assert [e[1]["job_id"] for e in entries] == ids
        assert {k: entries[0][1][k] for k in ("source_id", "target_table", "payload", "attempt")} == {
            "source_id": "src", "target_table": table, "payload": '{"n": 0}', "attempt": "1"}
        assert await get_redis().keys("ingestion_jobs:*") == [stream]
        assert [g["name"] for g in await get_redis().xinfo_groups(stream)] == [CONSUMER_GROUP]
        assert await get_queue_depth() == 3

    async def test_enqueue_records_pending_everywhere(self, table):
        job_id = await _enqueue(table, {"a": 1})
        job = await get_job(job_id)
        assert (job["status"], job["attempt"], job["result"]) == ("PENDING", 1, None)
        row = await _row(job_id)
        assert (row["status"], row["raw_payload"], row["source_id"]) == ("PENDING", {"a": 1}, "src")
        assert 0 < await get_redis().ttl(f"job:{job_id}:status") <= settings.job_ttl_s

    async def test_repeating_an_enqueue_adds_nothing(self, table):
        job_id = str(uuid4())
        for _ in range(2):          # what the retry after a timeout does
            await enqueue_job(job_id, "src", table, {"a": 1})
        assert await get_queue_depth() == 1

    async def test_enqueue_works_while_the_database_is_down(self, table, dead_primary, monkeypatch):
        monkeypatch.setattr("app.queue.jobs._ROW_INSERT_TIMEOUT_S", 0.2)
        job_id = await _enqueue(table)
        assert (await get_job(job_id))["status"] == "PENDING"


def test_the_api_process_does_not_load_the_graph():
    code = ("import sys, app.main; "
            "print([m for m in sys.modules if m == 'app.graph.supervisor' or m.startswith('app.workers')])")
    out = subprocess.run([sys.executable, "-W", "ignore", "-c", code],
                         capture_output=True, text=True, check=True).stdout
    assert out.strip() == "[]"


# ═══════════════════════════════════════════════════════════════════════════════
# Normal processing
# ═══════════════════════════════════════════════════════════════════════════════

class TestProcessing:

    async def test_real_graph_end_to_end(self, table):
        job_id = await _enqueue(table, {"note": "hello", "qty": 3})
        assert await _worker(table).step() is True
        job = await get_job(job_id)
        assert (job["status"], job["terminal_status"]) == ("SUCCESS", "SUCCESS")
        assert job["worker_id"] == f"worker-{assign_worker(table)}"
        assert job["current_node"] is None
        assert [n["node"] for n in job["nodes"]] == [
            "connectivity_guard", "inspector", "ddl", "validation", "execution", "memory"]
        assert all(n["status"] == "done" and n["completed_at"] >= n["started_at"] for n in job["nodes"])
        assert job["result"]["trace_memory"] == {"memory_written": True}
        row = await _row(job_id)
        assert (row["status"], row["terminal_status"], row["result"]) == (
            "SUCCESS", "SUCCESS", job["result"])
        assert row["enqueued_at"] <= row["started_at"] <= row["completed_at"]
        assert await _count(table) == 1
        # Acknowledged and deleted: the stream does not grow.
        assert await get_redis().xlen(worker_stream_name(assign_worker(table))) == 0
        assert await get_queue_depth() == 0
        assert await get_redis().exists(f"job:{job_id}:checkpoint") == 0

    @pytest.mark.parametrize(("outcome", "status"), [
        ("SUCCESS", "SUCCESS"), ("DLQ", "FAILED"), ("PENDING_REVIEW", "FAILED"), (None, "FAILED")])
    async def test_job_status_per_graph_outcome(self, table, fake_graph, outcome, status):
        fake_graph.outcome = outcome
        job_id = await _enqueue(table)
        await _worker(table).step()
        job = await get_job(job_id)
        assert (job["status"], job["terminal_status"]) == (status, outcome)
        assert (await _row(job_id))["status"] == status

    async def test_current_node_while_running(self, table, fake_graph):
        fake_graph.gate = asyncio.Event()
        job_id = await _enqueue(table)
        async with _running(_worker(table).step()):
            async def at_execution():
                job = await get_job(job_id)
                return job if job["current_node"] == "execution" else None
            job = await _until(at_execution)
            assert job["status"] == "RUNNING" and job["started_at"]
            assert [(n["node"], n["status"]) for n in job["nodes"]] == [
                ("connectivity_guard", "done"), ("inspector", "done"), ("execution", "running")]
            assert (await _row(job_id))["status"] == "RUNNING"
            assert await get_queue_depth() == 1           # pending
            fake_graph.gate.set()
            assert (await wait_for_job(job_id, 3))["status"] == "SUCCESS"

    async def test_graph_exception_is_crashed_and_the_worker_goes_on(self, table, fake_graph, fast):
        fake_graph.fail_with = RuntimeError("boom")
        bad = await _enqueue(table)
        async with _running(_worker(table).run()):
            job = await wait_for_job(bad, 3)
            assert job["status"] == "CRASHED" and "boom" in job["terminal_reason"]
            assert job["nodes"][-1]["status"] == "error"
            fake_graph.fail_with = None
            assert (await wait_for_job(await _enqueue(table), 3))["status"] == "SUCCESS"
        assert fake_graph.runs.count(bad) == 1

    async def test_malformed_entry_is_dropped(self, table, fake_graph):
        worker = _worker(table)
        await worker.ensure_group()
        await get_redis().xadd(worker.stream, {"job_id": "x", "payload": "{"})
        await worker.step()
        assert await get_queue_depth() == 0 and fake_graph.runs == []

    async def test_payload_postgres_cannot_store_is_still_recorded(self, table, fake_graph):
        job_id = await _enqueue(table, {"nul": "a\x00b", "nan": float("nan"), "lone": "\ud800"})
        await _worker(table).step()
        assert (await get_job(job_id))["status"] == "SUCCESS"
        assert (await _row(job_id))["raw_payload"] == {"nul": "a\ufffdb", "nan": None, "lone": "?"}


class TestSameTable:

    async def test_two_concurrent_jobs_serialise_and_add_the_column_once(self, table, monkeypatch):
        first, second = await asyncio.gather(
            _enqueue(table, {"amount": 1}), _enqueue(table, {"amount": 2}))
        async with _running(_worker(table).run()):
            jobs = [await wait_for_job(j, 15) for j in (first, second)]
        assert [j["terminal_status"] for j in jobs] == ["SUCCESS", "SUCCESS"]
        assert sorted(j["result"]["trace_inspector"]["has_drift"] for j in jobs) == [False, True]
        assert await _count(table) == 2
        ddl = await _query("SELECT 1 FROM schema_migration_log WHERE table_name = %s", table)
        assert len(ddl) == 1
        a, b = sorted(jobs, key=lambda j: j["started_at"])
        assert a["completed_at"] <= b["started_at"]

    async def test_other_tables_run_in_parallel(self, table, fake_graph, fast, monkeypatch):
        other = next(f"{table}_{i}" for i in range(100)
                     if assign_worker(f"{table}_{i}") != assign_worker(table))
        fake_graph.gate = asyncio.Event()
        try:
            jobs = [await _enqueue(table), await _enqueue(table), await _enqueue(other)]
            async with _running(_worker(table).run()), _running(_worker(other).run()):
                async def two_active():
                    return fake_graph.active == 2
                await _until(two_active)
                await asyncio.sleep(0.2)
                assert fake_graph.max_active == 2       # never two for the same table
                fake_graph.gate.set()
                assert [(await wait_for_job(j, 3))["status"] for j in jobs] == ["SUCCESS"] * 3
        finally:
            await _cleanup_table(other)


# ═══════════════════════════════════════════════════════════════════════════════
# DB_UNAVAILABLE
# ═══════════════════════════════════════════════════════════════════════════════

class TestDbUnavailable:

    async def test_requeued_after_the_delay_without_blocking_the_worker(
        self, table, fast, monkeypatch,
    ):
        monkeypatch.setattr(settings, "job_requeue_delay_s", 1.0)
        guard = AsyncMock(side_effect=[False, True, True])
        monkeypatch.setattr(guard_node_mod, "check_primary", guard)
        delayed_job = await _enqueue(table, {"n": 1})
        started = time.monotonic()
        async with _running(_worker(table).run()):
            async def waiting():
                return (await get_queue_stats())[assign_worker(table)]["delayed"] == 1
            await _until(waiting)
            job = await get_job(delayed_job)
            assert (job["status"], job["attempt"], job["worker_id"]) == ("PENDING", 2, None)
            assert await get_queue_depth() == 0
            # Another job of the same worker completes during the delay.
            other = await wait_for_job(await _enqueue(table, {"n": 2}), 5)
            assert other["terminal_status"] == "SUCCESS"
            assert time.monotonic() - started < 1.0
            assert (await get_job(delayed_job))["status"] == "PENDING"
            job = await wait_for_job(delayed_job, 5)
        assert time.monotonic() - started >= 1.0
        assert (job["status"], job["attempt"]) == ("SUCCESS", 2)
        assert await _count(table) == 2

    async def test_crashed_after_three_attempts_and_nothing_written(self, table, fast, monkeypatch):
        guard = AsyncMock(return_value=False)
        monkeypatch.setattr(guard_node_mod, "check_primary", guard)
        job_id = await _enqueue(table)
        async with _running(_worker(table).run()):
            job = await wait_for_job(job_id, 5)
            await _until(lambda: _is_acked(table))
        assert (job["status"], job["terminal_status"], job["attempt"]) == (
            "CRASHED", "DB_UNAVAILABLE", 3)
        assert "gave up after 3 attempts" in job["terminal_reason"]
        assert guard.await_count == 3
        assert (await _row(job_id))["status"] == "CRASHED"
        assert await _query("SELECT 1 FROM information_schema.tables WHERE table_name = %s", table) == []
        assert (await get_queue_stats())[assign_worker(table)] == {
            "worker_id": job["worker_id"], "lag": 0, "pending": 0, "depth": 0, "delayed": 0}

    async def test_requeue_is_atomic_and_repeatable(self, table, fake_graph, fast):
        """A repeated re-queue (after a timeout) must not schedule the job twice."""
        fake_graph.outcome = "DB_UNAVAILABLE"
        await _enqueue(table)
        worker = _worker(table)
        real, calls = worker._script, []

        async def spy(lua, keys, args):
            if lua is graph_worker._REQUEUE_LUA:
                calls.append(await real(lua, keys, args))
            return await real(lua, keys, args)

        worker._script = spy
        await worker.step()
        assert calls == [1]
        assert await get_redis().zcard(worker.delayed) == 1
        assert await get_redis().xlen(worker.stream) == 0

    async def test_failed_requeue_leaves_the_job_pending(self, table, fake_graph, fast):
        fake_graph.outcome = "DB_UNAVAILABLE"
        job_id = await _enqueue(table)
        worker = _worker(table)
        real = worker._script

        async def broken(lua, keys, args):
            if lua is graph_worker._REQUEUE_LUA:
                raise ConnectionError("redis went away")
            return await real(lua, keys, args)

        worker._script = broken
        with pytest.raises(ConnectionError):
            await worker.step()
        assert len(await _pending(table)) == 1          # not lost: reclaimed later
        worker._script = real
        fake_graph.outcome = "SUCCESS"
        await asyncio.sleep(0.45)
        await worker.step()
        assert (await get_job(job_id))["status"] == "SUCCESS"

    async def test_real_outage_then_recovery(
        self, table, live_primary, dead_primary, fake_graph, fast, monkeypatch,
    ):
        """Database down: CRASHED is recorded in Redis; the row follows when it is back."""
        monkeypatch.setattr("app.queue.jobs._ROW_INSERT_TIMEOUT_S", 0.1)
        monkeypatch.setattr(graph_worker, "_ROW_WRITE_TIMEOUT_S", 0.1)
        monkeypatch.setattr(settings, "guard_timeout_s", -2.8)     # claim gives up after 0.2 s
        monkeypatch.setattr(settings, "job_requeue_delay_s", 0.05)
        job_id = await _enqueue(table)
        async with _running(_worker(table).run()):
            async def crashed():
                return await get_redis().get(f"job:{job_id}:status") == "CRASHED"
            await _until(crashed)
            await asyncio.sleep(0.2)
            assert len(await _pending(table)) == 1      # row not written, so not ACKed
            monkeypatch.setattr(db_connection, "primary_pool", live_primary)
            await _until(lambda: _is_acked(table))
        row = await _row(job_id)
        assert (row["status"], row["terminal_status"]) == ("CRASHED", "DB_UNAVAILABLE")
        assert fake_graph.runs == []


async def _is_acked(table: str) -> bool:
    return await _pending(table) == []


# ═══════════════════════════════════════════════════════════════════════════════
# Crash recovery
# ═══════════════════════════════════════════════════════════════════════════════

class TestReclaim:

    async def test_abandoned_job_is_reclaimed_once_idle_long_enough(self, table, fast):
        job_id = await _enqueue(table)
        await _crash_after_delivery(table)
        worker = _worker(table)
        assert await worker.step() is False             # too early
        await asyncio.sleep(0.45)
        assert await worker.step() is True
        assert (await get_job(job_id))["status"] == "SUCCESS"
        assert await _count(table) == 1 and await _is_acked(table)

    async def test_running_job_is_never_reclaimed(self, table, fake_graph, fast):
        """The job takes 3x the idle limit; a second process keeps trying to take it."""
        fake_graph.seconds = 1.2
        job_id = await _enqueue(table)
        thief = _worker(table, owner="other-process")
        async with _running(_worker(table).run()):
            await _until(lambda: _started(fake_graph))
            attempts = 0
            while (await get_job(job_id))["status"] == "RUNNING":
                assert await thief._reclaim_one() is None
                assert not await thief.acquire_lease()
                attempts += 1
                await asyncio.sleep(0.05)
        assert attempts > 10
        assert fake_graph.runs == [job_id]
        assert (await get_job(job_id))["status"] == "SUCCESS"

    async def test_without_heartbeats_it_would_be(self, table, fake_graph, fast, monkeypatch):
        """Control for the test above: the heartbeat is what protects the entry."""
        monkeypatch.setattr(settings, "worker_heartbeat_s", 60)
        fake_graph.seconds = 1.0
        await _enqueue(table)
        async with _running(_worker(table).run()):
            await _until(lambda: _started(fake_graph))
            await asyncio.sleep(0.5)
            assert await _worker(table, owner="other-process")._reclaim_one() is not None

    async def test_heartbeat_does_not_count_as_a_delivery(self, table, fake_graph, fast):
        fake_graph.seconds = 0.5
        await _enqueue(table)
        async with _running(_worker(table).run()):
            await _until(lambda: _started(fake_graph))
            await asyncio.sleep(0.3)
            (entry,) = await _pending(table)
            assert entry["times_delivered"] == 1
            assert entry["time_since_delivered"] < 250

    async def test_terminal_in_redis_is_not_run_again(self, table, fake_graph, fast, monkeypatch):
        """Died between storing the result and the ACK."""
        job_id = await _enqueue(table)
        worker = _worker(table)
        monkeypatch.setattr(worker, "_write_row_and_ack", AsyncMock())
        await worker.step()
        assert len(await _pending(table)) == 1 and (await _row(job_id))["status"] == "RUNNING"
        await asyncio.sleep(0.45)
        await _worker(table).step()
        assert fake_graph.runs == [job_id]
        row = await _row(job_id)
        assert row["status"] == "SUCCESS" and row["started_at"] is not None
        assert await _is_acked(table)

    async def test_terminal_in_the_table_only_is_not_run_again(self, table, fake_graph, fast, monkeypatch):
        """Died before the ACK, and Redis lost the result."""
        job_id = await _enqueue(table)
        worker = _worker(table)
        monkeypatch.setattr(worker, "_ack", AsyncMock())
        await worker.step()
        await get_redis().delete(*await get_redis().keys(f"job:{job_id}:*"))
        await asyncio.sleep(0.45)
        await _worker(table).step()
        assert fake_graph.runs == [job_id]
        assert await get_redis().get(f"job:{job_id}:status") == "SUCCESS"      # restored
        assert (await get_job(job_id))["result"]["terminal_status"] == "SUCCESS"
        assert await _is_acked(table)

    async def test_died_after_the_insert_does_not_insert_twice(self, table, fast, monkeypatch):
        """Real graph, killed inside memory_node: the checkpoint finishes the job."""
        in_memory_node = asyncio.Event()

        async def hang(_text):
            in_memory_node.set()
            await asyncio.sleep(60)

        monkeypatch.setattr(memory_node_mod, "_safe_embed", hang)
        job_id = await _enqueue(table)
        async with _running(_worker(table).run()):
            await asyncio.wait_for(in_memory_node.wait(), 10)
            assert await _count(table) == 1
        assert (await get_job(job_id))["status"] == "RUNNING"      # as a dead worker leaves it
        await asyncio.sleep(0.45)
        await _worker(table).step()
        job = await get_job(job_id)
        assert (job["status"], job["terminal_status"]) == ("SUCCESS", "SUCCESS")
        assert job["result"]["trace_memory"] == {"memory_written": False}
        assert await _count(table) == 1
        assert await _is_acked(table)

    @pytest.mark.parametrize("back_before_the_ack", [True, False])
    async def test_result_that_redis_did_not_take_is_not_lost(
        self, table, fake_graph, fast, monkeypatch, back_before_the_ack,
    ):
        """An ACK without a result would show the job as RUNNING until its keys expire."""
        real, calls = GraphWorker._store_result, []

        async def failing(self, *args):
            calls.append(1)
            if len(calls) <= (5 if back_before_the_ack else 6):
                raise RedisConnectionError("down")
            await real(self, *args)

        monkeypatch.setattr(GraphWorker, "_store_result", failing)
        monkeypatch.setattr(graph_worker.asyncio, "sleep", _no_backoff(asyncio.sleep))
        job_id = await _enqueue(table)
        await _worker(table).step()
        assert (await _row(job_id))["status"] == "SUCCESS"
        assert await _is_acked(table) is back_before_the_ack
        if not back_before_the_ack:
            time.sleep(0.45)
            await _worker(table).step()
        assert (await get_job(job_id))["status"] == "SUCCESS"
        assert await _is_acked(table) and len(fake_graph.runs) == 1

    async def test_crashed_after_three_reclaims(self, table, fake_graph, fast, monkeypatch):
        monkeypatch.setattr(settings, "job_reclaim_idle_s", 0.05)
        fake_graph.gate = asyncio.Event()                     # every run "dies" in execution
        job_id = await _enqueue(table)
        for run in range(1, 5):                               # first delivery + 3 reclaims
            async with _running(_worker(table).step()):
                async def running():
                    return len(fake_graph.runs) == run
                await _until(running)
            await asyncio.sleep(0.06)
        await _worker(table).step()
        assert len(fake_graph.runs) == 4
        job = await get_job(job_id)
        assert (job["status"], job["terminal_status"]) == ("CRASHED", None)
        assert "died 4 times" in job["terminal_reason"]
        assert (await _row(job_id))["status"] == "CRASHED" and await _is_acked(table)


# Runs one job in a process of its own and SIGKILLs that process when the checkpoint
# is about to be saved: the graph's write has committed, nothing else is recorded.
_KILLED_WORKER = """
import asyncio, os, signal, sys
from unittest.mock import AsyncMock
from app.config import settings
settings.postgres_dsn, settings.redis_url = sys.argv[2], sys.argv[3]
settings.replica_postgres_dsn = None
from app.db.connection import init_pool
from app.semantic import embeddings
from app.workers.graph_worker import GraphWorker

embeddings._embed_gemini = AsyncMock(return_value=[0.1] * 768)

async def die(self, job, state):
    os.kill(os.getpid(), signal.SIGKILL)

GraphWorker._checkpoint = die

async def main():
    await init_pool()
    await GraphWorker(int(sys.argv[1]), "killed").step()

asyncio.run(main())
"""


class TestAtMostOnce:
    """The worker dies between the commit of the row (or DLQ row) and the checkpoint."""

    async def _run_and_kill(self, table: str) -> None:
        proc = await asyncio.create_subprocess_exec(
            sys.executable, "-c", _KILLED_WORKER,
            str(assign_worker(table)), _PLAIN_DSN, settings.redis_url,
            stdout=asyncio.subprocess.DEVNULL, stderr=asyncio.subprocess.PIPE)
        _, stderr = await asyncio.wait_for(proc.communicate(), 60)
        assert proc.returncode == -9, stderr.decode()[-2000:]

    async def _dlq_rows(self, table: str) -> int:
        return len(await _query(
            "SELECT 1 FROM dlq_ingestion_failures WHERE target_table = %s", table))

    async def test_row_is_inserted_once(self, table, fast):
        job_id = await _enqueue(table)
        await self._run_and_kill(table)
        assert await _count(table) == 1
        assert await get_redis().get(f"job:{job_id}:checkpoint") is None
        assert (await _row(job_id))["status"] == "RUNNING"

        await asyncio.sleep(0.45)
        await _worker(table).step()
        assert await _count(table) == 1
        job = await get_job(job_id)
        assert (job["status"], job["terminal_status"]) == ("SUCCESS", "SUCCESS")
        assert "Inserted row id=1" in job["terminal_reason"]
        assert (await _row(job_id))["status"] == "SUCCESS" and await _is_acked(table)

    async def test_dead_letter_is_written_once(self, table, fast):
        await _execute(
            f"CREATE TABLE {table} (id BIGSERIAL PRIMARY KEY, code TEXT UNIQUE)",
            f"INSERT INTO {table} (code) VALUES ('taken')")
        job_id = await _enqueue(table, {"code": "taken"})
        await self._run_and_kill(table)
        assert await self._dlq_rows(table) == 1

        await asyncio.sleep(0.45)
        await _worker(table).step()
        assert await self._dlq_rows(table) == 1 and await _count(table) == 1
        job = await get_job(job_id)
        assert (job["status"], job["terminal_status"]) == ("FAILED", "DLQ")
        assert "CONSTRAINT_VIOLATION" in job["terminal_reason"]
        assert await _is_acked(table)

    async def test_without_the_marker_the_row_would_be_doubled(self, table, fast):
        """Control: the kill really hits the window that the marker closes."""
        job_id = await _enqueue(table)
        await self._run_and_kill(table)
        await _execute(f"DELETE FROM ingestion_job_writes WHERE job_id = '{job_id}'")
        await asyncio.sleep(0.45)
        await _worker(table).step()
        assert await _count(table) == 2

    async def test_a_run_the_lookup_missed_cannot_commit(self, table, fast, monkeypatch):
        """As if two processes ran the job at once: the second write rolls back."""
        job_id = await _enqueue(table)
        await self._run_and_kill(table)
        real, calls = job_writes.fetch, []

        async def fetch(wanted):
            calls.append(wanted)
            return None if len(calls) == 1 else await real(wanted)

        monkeypatch.setattr(job_writes, "fetch", fetch)
        await asyncio.sleep(0.45)
        await _worker(table).step()
        assert await _count(table) == 1
        assert (await get_job(job_id))["terminal_status"] == "SUCCESS"

    async def test_marker_outranks_the_reclaim_limit(self, table, fast, monkeypatch):
        monkeypatch.setattr(settings, "job_max_reclaims", 0)
        job_id = await _enqueue(table)
        await self._run_and_kill(table)
        await asyncio.sleep(0.45)
        await _worker(table).step()
        assert (await get_job(job_id))["status"] == "SUCCESS" and await _count(table) == 1

    async def test_lookup_without_a_database_retries_later(self, table, fast, monkeypatch):
        job_id = await _enqueue(table)
        await self._run_and_kill(table)
        with monkeypatch.context() as patched:
            patched.setattr(job_writes, "fetch",
                            AsyncMock(side_effect=psycopg.OperationalError("down")))
            await asyncio.sleep(0.45)
            await _worker(table).step()
        assert (await get_job(job_id))["status"] == "PENDING"
        await asyncio.sleep(0.35)
        await _worker(table).step()
        assert (await get_job(job_id))["status"] == "SUCCESS" and await _count(table) == 1


async def _started(graph: FakeGraph) -> bool:
    return graph.active > 0


async def _statuses() -> list[str]:
    redis = get_redis()
    return [await redis.get(k) for k in await redis.keys("job:*:status")]


class TestLease:

    async def test_only_one_process_consumes_a_stream(self, table, fake_graph, fast):
        first, second = _worker(table, "process-a"), _worker(table, "process-b")
        async with _running(second.run()):
            await _until(second.acquire_lease)
            async with _running(first.run()):
                job = await wait_for_job(await _enqueue(table), 3)
                assert job["status"] == "SUCCESS"
                assert await get_redis().get(first.lease) == "process-b"
                assert not await first.acquire_lease()
        assert await first.acquire_lease()                  # released on exit

    async def test_losing_the_lease_abandons_the_job(self, table, fake_graph, fast):
        fake_graph.gate = asyncio.Event()
        await _enqueue(table)
        worker = _worker(table)
        await worker.acquire_lease()
        step = asyncio.create_task(worker.step())
        await _until(lambda: _started(fake_graph))
        await get_redis().set(worker.lease, "other-process")
        await worker._heartbeat()
        with pytest.raises(LeaseLost):
            await step
        assert fake_graph.active == 0
        assert await _statuses() == ["RUNNING"]
        assert len(await _pending(table)) == 1              # the new owner will reclaim it


# ═══════════════════════════════════════════════════════════════════════════════
# Manager
# ═══════════════════════════════════════════════════════════════════════════════

class TestManager:

    @pytest.fixture(autouse=True)
    def _alive_file(self, tmp_path, monkeypatch):
        self.alive = tmp_path / "alive"
        monkeypatch.setattr(settings, "worker_alive_file", str(self.alive))

    async def test_one_group_per_stream_and_the_alive_file(self, table, fast):
        manager = WorkerManager()
        async with _running(manager.supervise()):
            async def ready():
                return len(await get_redis().keys("ingestion_jobs:worker-?")) == settings.worker_count
            await _until(ready)
            for i in range(settings.worker_count):
                (group,) = await get_redis().xinfo_groups(worker_stream_name(i))
                assert group["name"] == CONSUMER_GROUP
            assert self.alive.exists()

    async def test_dead_worker_is_restarted_then_reclaims_its_job(
        self, table, fake_graph, fast, monkeypatch,
    ):
        real, died = GraphWorker._handle, []

        async def die_once(self, job):
            if not died:
                died.append(self.index)
                raise MemoryError("worker bug")
            await real(self, job)

        monkeypatch.setattr(GraphWorker, "_handle", die_once)
        job_id = await _enqueue(table)
        manager = WorkerManager()
        async with _running(manager.supervise()):
            job = await wait_for_job(job_id, 8)
            assert len(manager.tasks) == settings.worker_count
        assert died == [assign_worker(table)]
        assert job["status"] == "SUCCESS" and fake_graph.runs == [job_id]

    async def test_stop_lets_the_running_job_finish(self, table, fake_graph, fast):
        fake_graph.seconds = 0.4
        first, second = await _enqueue(table), await _enqueue(table)
        manager = WorkerManager()
        async with _running(manager.supervise()) as task:
            await _until(lambda: _started(fake_graph))
            manager.request_stop()
            await asyncio.wait_for(task, 5)
        assert (await get_job(first))["status"] == "SUCCESS"
        assert (await get_job(second))["status"] == "PENDING"   # left for the next process
        assert await get_redis().keys("ingestion_jobs:*:lease") == []

    async def test_stop_abandons_a_job_that_overruns_the_grace(self, table, fake_graph, fast, monkeypatch):
        monkeypatch.setattr(settings, "worker_shutdown_grace_s", 0.1)
        fake_graph.gate = asyncio.Event()
        await _enqueue(table)
        manager = WorkerManager()
        async with _running(manager.supervise()) as task:
            await _until(lambda: _started(fake_graph))
            manager.request_stop()
            await asyncio.wait_for(task, 5)
        assert len(await _pending(table)) == 1

    async def test_stranded_streams_are_reported(self, monkeypatch, caplog):
        await get_redis().xadd("ingestion_jobs:worker-3", {"n": 1})
        monkeypatch.setattr(settings, "worker_count", 2)
        await worker_manager.warn_about_stranded_streams()
        assert "ingestion_jobs:worker-3" in caplog.text

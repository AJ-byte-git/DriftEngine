"""
app/workers/graph_worker.py
───────────────────────────
One worker: consumes one Redis stream, one job at a time, and runs the graph.

Loop
    1. hold the stream's lease            (one consuming process per stream)
    2. move due delayed jobs to the stream
    3. reclaim one abandoned entry, else read one new entry
    4. process it

Because reclaiming happens only between jobs, a worker can never reclaim the job
it is running.  Two things protect a running job from *another* process: the
heartbeat resets the entry's idle time (XCLAIM ... JUSTID, which does not count as
a delivery), and only the lease holder reads or reclaims from the stream.  LLM calls
run in threads, so a slow one does not stop the heartbeat.

Life of an entry — it stays pending (un-ACKed) until its job is safely recorded:

    terminal outcome   Redis result → ingestion_jobs row → XACK + XDEL
    DB_UNAVAILABLE     one Lua script: XACK + XDEL + ZADD to the delayed set
    anything fails     no ACK; the entry is reclaimed after ``job_reclaim_idle_s``

XDEL on ACK keeps the stream down to queued and running jobs.  There is no MAXLEN:
trimming could drop a job nobody has processed.

What a reclaimed job does
    already terminal (Redis or the table)   only the missing bookkeeping, no second run
    checkpoint saved                        finished from the checkpoint, no second run
    payload stored, no checkpoint           finished from the marker, no second run
    none of these                           runs again, up to ``job_max_reclaims`` times,
                                            then CRASHED

At most one stored payload per job
    The row (or DLQ row) commits inside the graph; the checkpoint is written right after,
    before memory_node starts.  If the process dies between those two, only the marker
    tells what happened: ingestion_job_writes gets the job_id in the same transaction as
    the row (app/db/job_writes.py).  The marker holds the outcome but not the trace, so
    the result of such a job has empty trace_* fields, and no memory record is written.
    Two processes that run the same job at once are covered too: the marker's primary key
    lets one of them commit, and the other takes over its outcome.
    DDL is not affected: a second run sees NO_DRIFT.
"""

from __future__ import annotations

import asyncio
import json
import logging
from dataclasses import dataclass
from datetime import datetime
from typing import Any, Awaitable, Callable

import psycopg
from redis.exceptions import RedisError, ResponseError

from app.cache import get_redis
from app.config import settings
from app.db import ingestion_jobs, job_writes
from app.db.ingestion_jobs import TERMINAL_STATUSES, pg_safe
from app.graph.supervisor import compiled
from app.graph.trace import build_result
from app.observability import metrics, tracing
from app.queue.fcfs import table_lock
from app.queue.jobs import job_key, utcnow
from app.queue.streams import (
    CONSUMER_GROUP,
    delayed_set_name,
    lease_name,
    worker_name,
    worker_stream_name,
)

logger = logging.getLogger(__name__)

_READ_BLOCK_MS = 1000
_REDIS_TIMEOUT_S = 5.0
_ROW_WRITE_TIMEOUT_S = 5.0
_PROGRESS_TIMEOUT_S = 1.0
_PROMOTE_BATCH = 100

# Errors meaning "the database is not there", as opposed to "it rejected the statement".
_DB_CONNECTION_ERRORS = (psycopg.OperationalError, OSError, asyncio.TimeoutError)

_JOB_STATUS = {"SUCCESS": "SUCCESS", "DLQ": "FAILED", "PENDING_REVIEW": "FAILED"}

# KEYS: lease.  ARGV: owner, ttl ms.  Takes or renews the lease; 0 if another owner has it.
_LEASE_LUA = """
local cur = redis.call('GET', KEYS[1])
if cur and cur ~= ARGV[1] then return 0 end
redis.call('SET', KEYS[1], ARGV[1], 'PX', ARGV[2])
return 1
"""

_RELEASE_LEASE_LUA = """
if redis.call('GET', KEYS[1]) == ARGV[1] then return redis.call('DEL', KEYS[1]) end
return 0
"""

# KEYS: delayed set, stream.  ARGV: batch size.  Moves due jobs, oldest first.
_PROMOTE_LUA = """
local t = redis.call('TIME')
local now = tonumber(t[1]) + tonumber(t[2]) / 1000000
local due = redis.call('ZRANGEBYSCORE', KEYS[1], '-inf', now, 'LIMIT', 0, ARGV[1])
for _, member in ipairs(due) do
  redis.call('XADD', KEYS[2], '*', unpack(cjson.decode(member)))
  redis.call('ZREM', KEYS[1], member)
end
return #due
"""

# KEYS: stream, delayed set, job status, job meta, job progress
# ARGV: group, entry id, member, delay s, job ttl, next attempt
# Only the call that actually ACKs the entry schedules it, so a retry is a no-op.
_REQUEUE_LUA = """
if redis.call('XACK', KEYS[1], ARGV[1], ARGV[2]) == 0 then return 0 end
redis.call('XDEL', KEYS[1], ARGV[2])
local t = redis.call('TIME')
local due = tonumber(t[1]) + tonumber(t[2]) / 1000000 + tonumber(ARGV[4])
redis.call('ZADD', KEYS[2], due, ARGV[3])
redis.call('SET', KEYS[3], 'PENDING', 'EX', ARGV[5])
redis.call('HSET', KEYS[4], 'attempt', ARGV[6])
redis.call('HDEL', KEYS[4], 'started_at', 'worker_id')
redis.call('EXPIRE', KEYS[4], ARGV[5])
redis.call('DEL', KEYS[5])
return 1
"""


class LeaseLost(Exception):
    """Another process consumes this stream now; the running job was abandoned."""


@dataclass(frozen=True)
class Job:
    """One delivery of a job from the stream."""

    entry_id: str
    job_id: str
    source_id: str
    target_table: str
    payload: dict
    attempt: int            # DB_UNAVAILABLE attempts, 1-based
    enqueued_at: datetime
    deliveries: int         # 1 = first delivery; each reclaim adds 1
    traceparent: str = ""   # trace of the request that enqueued it

    @classmethod
    def parse(cls, entry_id: str, fields: dict[str, str], deliveries: int) -> "Job":
        """Raises KeyError / ValueError on a malformed entry."""
        payload = json.loads(fields["payload"])
        if not isinstance(payload, dict):
            raise ValueError("payload is not an object")
        return cls(
            entry_id=entry_id,
            job_id=fields["job_id"],
            source_id=fields["source_id"],
            target_table=fields["target_table"],
            payload=payload,
            attempt=int(fields["attempt"]),
            enqueued_at=datetime.fromisoformat(fields["enqueued_at"]),
            deliveries=deliveries,
            traceparent=fields.get("traceparent", ""),
        )

    def fields_for_attempt(self, attempt: int) -> list[str]:
        """Flat field/value list of the stream entry for a later attempt."""
        fields = [
            "job_id", self.job_id, "source_id", self.source_id,
            "target_table", self.target_table, "payload", json.dumps(self.payload),
            "attempt", str(attempt), "enqueued_at", self.enqueued_at.isoformat(),
        ]
        if self.traceparent:
            fields += ["traceparent", self.traceparent]
        return fields


def initial_state(job: Job) -> dict:
    """The GraphState a job starts with — every field present."""
    return {
        "payload":           job.payload,
        "target_table":      job.target_table,
        "source_id":         job.source_id,
        "job_id":            job.job_id,
        "db_reachable":      False,      # set True by connectivity_guard_node
        "drift_report":      None,
        "semantic_context":  None,
        "ddl_proposal":      None,
        "validation_result": None,
        "insert_statement":  None,
        "execution_error":   None,
        "heal_attempts":     0,
        "last_heal_sql":     None,
        "memory_written":    False,
        "terminal_status":   None,
        "terminal_reason":   None,
    }


class _Progress:
    """``job:{id}:progress`` — which node is running and which have run."""

    def __init__(self, job_id: str) -> None:
        self._key = job_key(job_id, "progress")
        self.current: str | None = None
        self.nodes: list[dict] = []

    async def started(self, node: str) -> None:
        self.current = node
        self.nodes.append(
            {"node": node, "status": "running",
             "started_at": utcnow().isoformat(), "completed_at": None}
        )
        await self._write()

    def completed(self, node: str) -> None:
        """Published together with the next node's start (or the end of the job)."""
        self._close(node, "done")

    async def failed(self) -> None:
        if self.current is not None:
            self._close(self.current, "error")
        await self.ended()

    async def ended(self) -> None:
        self.current = None
        await self._write()

    def _close(self, node: str, status: str) -> None:
        for entry in reversed(self.nodes):
            if entry["node"] == node and entry["completed_at"] is None:
                entry.update(status=status, completed_at=utcnow().isoformat())
                return

    async def _write(self) -> None:
        """Best effort: progress is informational and must not fail a job."""
        value = json.dumps({"current_node": self.current, "nodes": self.nodes})
        try:
            await asyncio.wait_for(
                get_redis().set(self._key, value, ex=settings.job_ttl_s), _PROGRESS_TIMEOUT_S
            )
        except (RedisError, OSError, asyncio.TimeoutError) as exc:
            logger.debug("progress not written (%s: %s)", type(exc).__name__, exc)


class GraphWorker:
    """Consumer of stream ``ingestion_jobs:worker-{index}``.

    ``owner`` identifies the process in the lease.  A worker restarted in the same
    process passes the same owner and resumes at once.
    """

    def __init__(self, index: int, owner: str) -> None:
        self.index = index
        self.owner = owner
        self.name = worker_name(index)
        self.stream = worker_stream_name(index)
        self.delayed = delayed_set_name(index)
        self.lease = lease_name(index)
        self._stop = asyncio.Event()
        self._entry_id: str | None = None                 # entry being processed
        self._graph_task: asyncio.Task | None = None
        self._lease_lost = False

    # ── Loop ──────────────────────────────────────────────────────────────────

    def stop(self) -> None:
        """Finish the current job, then return from ``run``."""
        self._stop.set()

    async def run(self) -> None:
        """Consume until ``stop()``.  Rides out Redis outages; other errors propagate
        (the manager restarts the worker and the entry is reclaimed later)."""
        heartbeat = asyncio.create_task(self._heartbeat_loop(), name=f"{self.name}-heartbeat")
        backoff = 0.5
        waiting_logged = False
        group_ready = False
        try:
            while not self._stop.is_set():
                try:
                    if not await self.acquire_lease():
                        if not waiting_logged:
                            logger.warning(
                                "%s: another process holds %s; waiting", self.name, self.lease)
                            waiting_logged = True
                        await self._sleep(1.0)
                        continue
                    waiting_logged = False
                    if not group_ready:
                        await self.ensure_group()
                        group_ready = True
                    await self.step()
                    backoff = 0.5
                except LeaseLost:
                    logger.error("%s: lease lost while running a job; job abandoned", self.name)
                except (RedisError, OSError, asyncio.TimeoutError) as exc:
                    logger.warning("%s: Redis error (%s: %s); retrying in %.1fs",
                                   self.name, type(exc).__name__, exc, backoff)
                    await self._sleep(backoff)
                    backoff = min(backoff * 2, 10.0)
        finally:
            heartbeat.cancel()
            await asyncio.gather(heartbeat, return_exceptions=True)
            await self._release_lease()

    async def step(self, block_ms: int | None = None) -> bool:
        """One pass of the loop.  True if a job was processed."""
        await self._script(_PROMOTE_LUA, [self.delayed, self.stream], [_PROMOTE_BATCH])
        try:
            delivery = await self._reclaim_one() or await self._read_one(
                _READ_BLOCK_MS if block_ms is None else block_ms)
        except ResponseError as exc:
            if "NOGROUP" not in str(exc):
                raise
            await self.ensure_group()
            return False
        if delivery is None:
            return False
        await self._process(*delivery)
        return True

    async def _sleep(self, seconds: float) -> None:
        try:
            await asyncio.wait_for(self._stop.wait(), seconds)
        except asyncio.TimeoutError:
            pass

    async def _script(self, lua: str, keys: list[str], args: list[Any]) -> Any:
        script = get_redis().register_script(lua)
        return await asyncio.wait_for(script(keys=keys, args=args), _REDIS_TIMEOUT_S)

    # ── Stream ────────────────────────────────────────────────────────────────

    async def ensure_group(self) -> None:
        try:
            await get_redis().xgroup_create(self.stream, CONSUMER_GROUP, id="0", mkstream=True)
        except ResponseError as exc:
            if "BUSYGROUP" not in str(exc):
                raise

    async def _read_one(self, block_ms: int) -> tuple[str, dict, int] | None:
        reply = await asyncio.wait_for(
            get_redis().xreadgroup(
                CONSUMER_GROUP, self.name, {self.stream: ">"}, count=1, block=block_ms
            ),
            block_ms / 1000 + _REDIS_TIMEOUT_S,
        )
        if not reply:
            return None
        entry_id, fields = reply[0][1][0]
        return entry_id, fields, 1

    async def _reclaim_one(self) -> tuple[str, dict, int] | None:
        """Take over the oldest entry of this stream that nobody has touched for a while."""
        idle_ms = int(settings.job_reclaim_idle_s * 1000)
        redis = get_redis()
        stale = await asyncio.wait_for(
            redis.xpending_range(
                self.stream, CONSUMER_GROUP, min="-", max="+", count=1, idle=idle_ms),
            _REDIS_TIMEOUT_S,
        )
        if not stale:
            return None
        entry_id, deliveries = stale[0]["message_id"], int(stale[0]["times_delivered"])
        # XCLAIM re-checks the idle time, and counts as one more delivery.
        claimed = await asyncio.wait_for(
            redis.xclaim(self.stream, CONSUMER_GROUP, self.name, idle_ms, [entry_id]),
            _REDIS_TIMEOUT_S,
        )
        if not claimed:
            return None
        logger.warning("%s: reclaimed entry %s (delivery %d)", self.name, entry_id, deliveries + 1)
        return claimed[0][0], claimed[0][1], deliveries + 1

    async def _ack(self, entry_id: str) -> None:
        async with get_redis().pipeline(transaction=True) as pipe:
            pipe.xack(self.stream, CONSUMER_GROUP, entry_id)
            pipe.xdel(self.stream, entry_id)
            await asyncio.wait_for(pipe.execute(), _REDIS_TIMEOUT_S)

    # ── Lease and heartbeat ───────────────────────────────────────────────────

    async def acquire_lease(self) -> bool:
        """Take or renew the lease.  It lasts three heartbeats, always less than the
        reclaim threshold."""
        ttl_ms = int(min(3 * settings.worker_heartbeat_s, settings.job_reclaim_idle_s) * 1000)
        return bool(await self._script(_LEASE_LUA, [self.lease], [self.owner, ttl_ms]))

    async def _release_lease(self) -> None:
        try:
            await self._script(_RELEASE_LEASE_LUA, [self.lease], [self.owner])
        except Exception as exc:  # noqa: BLE001 — it expires on its own
            logger.debug("%s: lease not released (%s)", self.name, exc)

    async def _heartbeat_loop(self) -> None:
        while True:
            await asyncio.sleep(settings.worker_heartbeat_s)
            try:
                await self._heartbeat()
            except (RedisError, OSError, asyncio.TimeoutError) as exc:
                logger.warning("%s: heartbeat failed (%s: %s)", self.name, type(exc).__name__, exc)

    async def _heartbeat(self) -> None:
        entry_id = self._entry_id
        if entry_id is None:
            return                         # between jobs the loop renews the lease itself
        if not await self.acquire_lease():
            # Two processes must not run DDL for the same tables: give the job up.
            if self._graph_task is not None:
                self._lease_lost = True
                self._graph_task.cancel()
            return
        if self._entry_id != entry_id:
            return                         # finished meanwhile
        await asyncio.wait_for(
            get_redis().xclaim(
                self.stream, CONSUMER_GROUP, self.name, 0, [entry_id], idle=0, justid=True),
            _REDIS_TIMEOUT_S,
        )

    # ── One job ───────────────────────────────────────────────────────────────

    async def _process(self, entry_id: str, fields: dict, deliveries: int) -> None:
        self._entry_id = entry_id
        self._lease_lost = False
        try:
            try:
                job = Job.parse(entry_id, fields, deliveries)
            except (KeyError, ValueError, TypeError) as exc:
                logger.error("%s: dropping malformed entry %s (%s: %s)",
                             self.name, entry_id, type(exc).__name__, exc)
                await self._ack(entry_id)
                return
            await self._handle_traced(job)
        finally:
            self._entry_id = None

    async def _handle_traced(self, job: Job) -> None:
        """``_handle`` in the job's span, a child of the request that enqueued it."""
        attributes = {
            "job.id": job.job_id, "job.source_id": job.source_id, "table.name": job.target_table,
            "job.attempt": job.attempt, "job.deliveries": job.deliveries, "worker.id": self.name,
        }
        with tracing.span("job.process", kind=tracing.SpanKind.CONSUMER, attributes=attributes,
                          parent=tracing.extract(job.traceparent)):
            metrics.job_started()
            try:
                await self._handle(job)
            finally:
                metrics.job_ended()

    async def _handle(self, job: Job) -> None:
        if await self._settle_if_terminal(job):
            return

        checkpoint = await get_redis().get(job_key(job.job_id, "checkpoint"))
        if checkpoint is not None:
            result = json.loads(checkpoint)
            logger.warning("%s: job %s finished from its checkpoint", self.name, job.job_id)
            await self._finish(job, _JOB_STATUS[result["terminal_status"]], result, None)
            return

        # A first delivery has not run before; the marker's primary key covers the rest.
        exhausted = job.deliveries - 1 > settings.job_max_reclaims
        if job.deliveries > 1 or job.attempt > 1:
            try:
                if await self._settle_if_written(job):
                    return
            except _DB_CONNECTION_ERRORS as exc:
                if not exhausted:
                    reason = ("DB_UNAVAILABLE: could not check whether an earlier run stored "
                              f"the payload ({type(exc).__name__})")
                    await self._db_unavailable(
                        job, self._bare_result(job, "DB_UNAVAILABLE", reason), utcnow(),
                        row_claimed=False)
                    return

        if exhausted:
            reason = (f"CRASHED: the worker died {job.deliveries - 1} times while running "
                      "this job; check the target table before sending it again")
            await self._finish(job, "CRASHED", self._bare_result(job, None, reason), None)
            return

        # The claim also detects a job that is terminal in the table but not in Redis.
        started_at = utcnow()
        try:
            claimed = await asyncio.wait_for(
                ingestion_jobs.claim(job.job_id, job.source_id, job.target_table, job.payload,
                                     job.enqueued_at, self.name, started_at),
                settings.guard_timeout_s + 3.0,
            )
        except _DB_CONNECTION_ERRORS as exc:
            reason = f"DB_UNAVAILABLE: could not claim the job ({type(exc).__name__})"
            await self._db_unavailable(
                job, self._bare_result(job, "DB_UNAVAILABLE", reason), started_at, row_claimed=False)
            return
        if not claimed:
            await self._settle_from_row(job)
            return

        await self._mark_running(job, started_at)
        try:
            state = await self._run_graph(job)
        except LeaseLost:
            raise                          # not finished and not ACKed: the new owner reclaims it
        except Exception as exc:  # noqa: BLE001 — a graph bug must not take the worker down
            # Also JobAlreadyWrittenError, and a connection lost during the COMMIT.
            try:
                if await self._settle_if_written(job, started_at):
                    return
            except psycopg.Error as lookup:
                logger.warning("%s: cannot tell whether job %s stored its payload (%s)",
                               self.name, job.job_id, type(lookup).__name__)
            logger.exception("%s: graph raised for job %s", self.name, job.job_id)
            reason = f"CRASHED: unhandled graph error: {type(exc).__name__}: {exc}"
            await self._finish(job, "CRASHED", self._bare_result(job, None, reason), started_at)
            return

        result = pg_safe(build_result(job.target_table, state))
        if result["terminal_status"] == "DB_UNAVAILABLE":
            await self._db_unavailable(job, result, started_at, row_claimed=True)
            return
        await self._finish(
            job, _JOB_STATUS.get(result["terminal_status"], "FAILED"), result, started_at)

    async def _settle_if_written(self, job: Job, started_at: datetime | None = None) -> bool:
        """An earlier run stored the payload but no outcome: finish with that outcome."""
        written = await asyncio.wait_for(
            job_writes.fetch(job.job_id), settings.guard_timeout_s + 3.0)
        if written is None:
            return False
        outcome, detail = written["outcome"], written["detail"]
        reason = (f"Inserted row id={detail}" if outcome == "SUCCESS"
                  else f"Dead-lettered: {detail}")
        reason += " (recorded by a run that was interrupted before it could report)"
        logger.warning("%s: job %s had already stored its payload", self.name, job.job_id)
        await self._finish(
            job, _JOB_STATUS[outcome], self._bare_result(job, outcome, reason), started_at)
        return True

    async def _run_graph(self, job: Job) -> dict:
        """Run the graph as a child task, so that losing the lease can cancel it."""
        self._graph_task = asyncio.create_task(self._stream_graph(job))
        try:
            return await self._graph_task
        except asyncio.CancelledError:
            if self._lease_lost:
                raise LeaseLost(job.job_id) from None
            self._graph_task.cancel()
            await asyncio.gather(self._graph_task, return_exceptions=True)
            raise
        finally:
            self._graph_task = None

    async def _stream_graph(self, job: Job) -> dict:
        progress = _Progress(job.job_id)
        state = initial_state(job)
        saved = False
        try:
            async with table_lock(job.target_table):
                # "debug" announces a node before it runs; "values" carries the state
                # after it.  The next node starts only when this body has returned.
                async for mode, event in compiled.astream(state, stream_mode=["debug", "values"]):
                    if mode == "values":
                        state = event
                        if not saved and state.get("terminal_status") in _JOB_STATUS:
                            await self._checkpoint(job, state)
                            saved = True
                    elif event["type"] == "task":
                        await progress.started(event["payload"]["name"])
                    elif event["type"] == "task_result":
                        progress.completed(event["payload"]["name"])
        except Exception:
            await progress.failed()
            raise
        await progress.ended()
        return state

    async def _checkpoint(self, job: Job, state: dict) -> None:
        """Save the outcome as soon as the graph has one (see the module docstring)."""
        result = json.dumps(pg_safe(build_result(job.target_table, state)))
        await self._retry(
            lambda: get_redis().set(
                job_key(job.job_id, "checkpoint"), result, ex=settings.job_ttl_s),
            f"checkpoint of job {job.job_id}", tries=3,
        )

    @staticmethod
    def _bare_result(job: Job, terminal_status: str | None, reason: str) -> dict:
        """Result of a job whose graph produced no usable state."""
        state = {**initial_state(job), "memory_written": None,
                 "terminal_status": terminal_status, "terminal_reason": reason}
        return pg_safe(build_result(job.target_table, state))

    # ── Recording ─────────────────────────────────────────────────────────────

    async def _retry(self, call, what: str, tries: int) -> bool:
        """Repeat an idempotent Redis write through a short outage.  False if it never worked."""
        for n in range(1, tries + 1):
            try:
                await asyncio.wait_for(call(), _REDIS_TIMEOUT_S)
                return True
            except (RedisError, OSError, asyncio.TimeoutError) as exc:
                logger.warning("%s: %s not written (try %d/%d): %s: %s",
                               self.name, what, n, tries, type(exc).__name__, exc)
                if n < tries:
                    await asyncio.sleep(0.2 * 2 ** (n - 1))
        return False

    async def _mark_running(self, job: Job, started_at: datetime) -> None:
        ttl = settings.job_ttl_s
        async with get_redis().pipeline(transaction=True) as pipe:
            pipe.set(job_key(job.job_id, "status"), "RUNNING", ex=ttl)
            pipe.hset(job_key(job.job_id, "meta"), mapping={
                "source_id": job.source_id, "target_table": job.target_table,
                "enqueued_at": job.enqueued_at.isoformat(), "attempt": job.attempt,
                "worker_id": self.name, "started_at": started_at.isoformat(),
            })
            pipe.expire(job_key(job.job_id, "meta"), ttl)
            pipe.delete(job_key(job.job_id, "progress"))
            await asyncio.wait_for(pipe.execute(), _REDIS_TIMEOUT_S)

    async def _finish(
        self, job: Job, status: str, result: dict, started_at: datetime | None
    ) -> None:
        """Record a terminal outcome, then ACK."""
        completed_at = utcnow()

        def store():
            return self._store_result(job, status, result, started_at, completed_at)

        what = f"result of job {job.job_id}"
        stored = await self._retry(store, what, tries=5)
        logger.info("%s: job %s %s terminal_status=%s table=%s", self.name, job.job_id, status,
                    result["terminal_status"], job.target_table)
        tracing.set_current(
            {"job.status": status, "job.terminal_status": result["terminal_status"]})
        metrics.record_latency(job.source_id, result["terminal_status"] or status,
                               (completed_at - job.enqueued_at).total_seconds())
        await self._write_row_and_ack(
            job, status, result, started_at, completed_at, self.name,
            may_ack=None if stored else lambda: self._retry(store, what, tries=1),
        )

    async def _store_result(
        self, job: Job, status: str, result: dict,
        started_at: datetime | None, completed_at: datetime,
    ) -> None:
        ttl = settings.job_ttl_s
        meta = {
            "source_id": job.source_id, "target_table": job.target_table,
            "enqueued_at": job.enqueued_at.isoformat(), "attempt": job.attempt,
            "worker_id": self.name, "completed_at": completed_at.isoformat(),
        }
        if started_at is not None:         # otherwise keep the one of the crashed run
            meta["started_at"] = started_at.isoformat()
        async with get_redis().pipeline(transaction=True) as pipe:
            pipe.set(job_key(job.job_id, "result"), json.dumps(result), ex=ttl)
            pipe.set(job_key(job.job_id, "status"), status, ex=ttl)
            pipe.hset(job_key(job.job_id, "meta"), mapping=meta)
            pipe.expire(job_key(job.job_id, "meta"), ttl)
            pipe.expire(job_key(job.job_id, "progress"), ttl)
            pipe.delete(job_key(job.job_id, "checkpoint"))
            await pipe.execute()

    async def _write_row_and_ack(
        self, job: Job, status: str, result: dict,
        started_at: datetime | None, completed_at: datetime, worker_id: str,
        may_ack: Callable[[], Awaitable[bool]] | None = None,
    ) -> None:
        """Write the table row, then ACK.

        If the database is unreachable the entry is left pending: it is reclaimed
        later, found to be terminal, and only this step is repeated.  The same if
        *may_ack* says False: Redis has no result, and would show the job as RUNNING
        for good once nothing is pending any more.
        """
        if started_at is None:
            raw = await get_redis().hget(job_key(job.job_id, "meta"), "started_at")
            started_at = datetime.fromisoformat(raw) if raw else None
        try:
            await asyncio.wait_for(
                ingestion_jobs.finish(
                    job_id=job.job_id, source_id=job.source_id, target_table=job.target_table,
                    payload=job.payload, status=status, result=result,
                    enqueued_at=job.enqueued_at, started_at=started_at,
                    completed_at=completed_at, worker_id=worker_id),
                _ROW_WRITE_TIMEOUT_S,
            )
        except _DB_CONNECTION_ERRORS as exc:
            logger.warning("%s: ingestion_jobs row of %s not written (%s); will retry",
                           self.name, job.job_id, type(exc).__name__)
            return
        except psycopg.Error:
            # The statement itself was rejected; repeating it cannot help.
            logger.exception("%s: ingestion_jobs row of %s rejected", self.name, job.job_id)
        if may_ack is not None and not await may_ack():
            return
        await self._ack(job.entry_id)

    async def _settle_if_terminal(self, job: Job) -> bool:
        """Redis says the job is finished: complete the bookkeeping instead of running it."""
        prefix = [job_key(job.job_id, part) for part in ("status", "result")]
        status, raw = await asyncio.wait_for(get_redis().mget(prefix), _REDIS_TIMEOUT_S)
        if status not in TERMINAL_STATUSES or raw is None:
            return False
        meta = await get_redis().hgetall(job_key(job.job_id, "meta"))
        async with get_redis().pipeline(transaction=True) as pipe:
            for part in ("status", "result", "meta"):       # keep them until this is done
                pipe.expire(job_key(job.job_id, part), settings.job_ttl_s)
            await pipe.execute()
        completed = meta.get("completed_at")
        await self._write_row_and_ack(
            job, status, json.loads(raw), None,
            datetime.fromisoformat(completed) if completed else utcnow(),
            meta.get("worker_id") or self.name,
        )
        return True

    async def _settle_from_row(self, job: Job) -> None:
        """The table says the job is finished but Redis does not: restore Redis, then ACK."""
        try:
            row = await asyncio.wait_for(
                ingestion_jobs.fetch(job.job_id, primary=True), _ROW_WRITE_TIMEOUT_S)
        except _DB_CONNECTION_ERRORS:
            return                         # still pending; reclaimed and settled later
        if row is not None and row["result"] is not None:
            await self._store_result(job, row["status"], row["result"], row["started_at"],
                                     row["completed_at"] or utcnow())
        await self._ack(job.entry_id)

    async def _db_unavailable(
        self, job: Job, result: dict, started_at: datetime, *, row_claimed: bool
    ) -> None:
        """Re-queue after a delay, or CRASHED on the last attempt.  Nothing was written."""
        if job.attempt >= settings.job_max_attempts:
            result["terminal_reason"] = (
                f"{result['terminal_reason']} — gave up after {job.attempt} attempts")
            await self._finish(job, "CRASHED", result, started_at)
            return
        next_attempt = job.attempt + 1
        await self._script(
            _REQUEUE_LUA,
            [self.stream, self.delayed]
            + [job_key(job.job_id, part) for part in ("status", "meta", "progress")],
            [CONSUMER_GROUP, job.entry_id, json.dumps(job.fields_for_attempt(next_attempt)),
             settings.job_requeue_delay_s, settings.job_ttl_s, next_attempt],
        )
        logger.warning("%s: job %s DB_UNAVAILABLE on attempt %d/%d; next try in %gs",
                       self.name, job.job_id, job.attempt, settings.job_max_attempts,
                       settings.job_requeue_delay_s)
        if row_claimed:
            try:
                await asyncio.wait_for(ingestion_jobs.mark_pending(job.job_id), 2.0)
            except Exception as exc:  # noqa: BLE001 — the next claim corrects the row
                logger.debug("%s: row of %s still RUNNING (%s)", self.name, job.job_id, exc)

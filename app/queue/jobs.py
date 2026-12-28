"""
app/queue/jobs.py
─────────────────
Ingestion jobs as the API sees them: enqueue, look up, wait for the result.
The worker side (claim, run, finish, re-queue) is in ``app.workers.graph_worker``.

Redis keys (TTL ``settings.job_ttl_s``)
    job:{id}:status       PENDING | RUNNING | SUCCESS | FAILED | CRASHED
    job:{id}:meta         hash: source_id, target_table, enqueued_at, started_at,
                          completed_at, worker_id, attempt
    job:{id}:progress     JSON {current_node, nodes: [{node, status, started_at, completed_at}]}
    job:{id}:result       JSON result body (app.graph.trace), set together with a
                          terminal status
    job:{id}:checkpoint   JSON result body saved as soon as the graph has an outcome,
                          before memory_node runs; deleted when the job finishes

Stream entry fields: job_id, source_id, target_table, payload (JSON), attempt, enqueued_at,
and traceparent (W3C) when tracing is on, so the worker's spans join the request's trace.

Enqueueing is one Lua script, so the stream entry, the job state and the
idempotency record exist together or not at all.  Unlike the gateway checks it
does **not** fail open: without Redis there is no job, and the caller gets an error.
"""

from __future__ import annotations

import asyncio
import json
import logging
import re
import time
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any

from app.cache import get_redis
from app.config import settings
from app.db import ingestion_jobs
from app.db.ingestion_jobs import TERMINAL_STATUSES
from app.gateway import REDIS_OP_TIMEOUT_S
from app.observability import tracing
from app.queue.streams import CONSUMER_GROUP, assign_worker, worker_stream_name

logger = logging.getLogger(__name__)

# Upper bound on the PENDING row insert, so a dead primary cannot stall the 202.
_ROW_INSERT_TIMEOUT_S = 2.0
_ROW_FETCH_TIMEOUT_S = 5.0

_JOB_ID_PATTERN = re.compile(r"[A-Za-z0-9_-]{1,64}")


class EnqueueError(Exception):
    """The job was not confirmed as enqueued."""


class IdempotencyLostError(Exception):
    """Another request took over the idempotency key before this one enqueued."""


class JobStoreUnavailable(Exception):
    """Neither Redis nor the read pool could answer."""


@dataclass(frozen=True)
class IdempotencyClaim:
    """What the enqueue script needs to turn an in-flight marker into a job record."""

    redis_key: str
    token: str
    req_hash: str


def job_key(job_id: str, part: str) -> str:
    return f"job:{job_id}:{part}"


def utcnow() -> datetime:
    return datetime.now(timezone.utc)


# KEYS: stream, job status, job meta [, idempotency key]
# ARGV: group, job ttl, job_id, source_id, target_table, payload, enqueued_at,
#       traceparent or "" [, token, idempotency record, idempotency ttl]
# The EXISTS check makes a repeated call for the same job_id a no-op, so the
# caller can safely retry after a timeout.
_ENQUEUE_LUA = """
if redis.call('EXISTS', KEYS[2]) == 1 then return 'OK' end
if KEYS[4] then
  local cur = redis.call('GET', KEYS[4])
  if cur then
    local ok, d = pcall(cjson.decode, cur)
    if not ok or type(d) ~= 'table' or d['token'] ~= ARGV[9] then return 'LOST' end
  end
end
if redis.call('EXISTS', KEYS[1]) == 0 then
  redis.call('XGROUP', 'CREATE', KEYS[1], ARGV[1], '0', 'MKSTREAM')
end
local entry = {'job_id', ARGV[3], 'source_id', ARGV[4], 'target_table', ARGV[5],
  'payload', ARGV[6], 'attempt', '1', 'enqueued_at', ARGV[7]}
if ARGV[8] ~= '' then
  entry[#entry + 1] = 'traceparent'
  entry[#entry + 1] = ARGV[8]
end
redis.call('XADD', KEYS[1], '*', unpack(entry))
redis.call('SET', KEYS[2], 'PENDING', 'EX', ARGV[2])
redis.call('HSET', KEYS[3], 'source_id', ARGV[4], 'target_table', ARGV[5],
  'enqueued_at', ARGV[7], 'attempt', '1')
redis.call('EXPIRE', KEYS[3], ARGV[2])
if KEYS[4] then redis.call('SET', KEYS[4], ARGV[10], 'EX', ARGV[11]) end
return 'OK'
"""


async def enqueue_job(
    job_id: str,
    source_id: str,
    target_table: str,
    payload: dict,
    idempotency: IdempotencyClaim | None = None,
) -> None:
    """Put the job on its table's worker stream and record it as PENDING.

    Raises ``EnqueueError`` if Redis did not confirm it, ``IdempotencyLostError`` if
    the idempotency key now belongs to another request.
    """
    enqueued_at = utcnow()
    keys = [
        worker_stream_name(assign_worker(target_table)),
        job_key(job_id, "status"),
        job_key(job_id, "meta"),
    ]
    args: list[Any] = [
        CONSUMER_GROUP, settings.job_ttl_s, job_id, source_id, target_table,
        json.dumps(payload), enqueued_at.isoformat(),
        "",                              # traceparent, set inside the span below
    ]
    if idempotency is not None:
        keys.append(idempotency.redis_key)
        record = {"state": "enqueued", "req_hash": idempotency.req_hash, "job_id": job_id}
        args += [idempotency.token, json.dumps(record), settings.idempotency_req_ttl_s]

    attributes = {"job.id": job_id, "job.source_id": source_id, "table.name": target_table}
    with tracing.span("queue.enqueue", kind=tracing.SpanKind.PRODUCER, attributes=attributes):
        args[7] = tracing.inject()
        script = get_redis().register_script(_ENQUEUE_LUA)
        outcome = None
        for attempt in (1, 2):
            try:
                outcome = await asyncio.wait_for(
                    script(keys=keys, args=args), timeout=REDIS_OP_TIMEOUT_S
                )
                break
            except Exception as exc:  # noqa: BLE001 — any Redis failure means "not confirmed"
                logger.error(
                    "enqueue_job: Redis failed for job_id=%s (try %d/2): %s: %s",
                    job_id, attempt, type(exc).__name__, exc,
                )
                if attempt == 2:
                    raise EnqueueError(str(exc) or type(exc).__name__) from exc
    if outcome == "LOST":
        raise IdempotencyLostError(job_id)

    # Best effort: the worker creates the row when it claims the job if this fails.
    try:
        await asyncio.wait_for(
            ingestion_jobs.insert_pending(
                job_id, source_id, target_table, payload, enqueued_at
            ),
            timeout=_ROW_INSERT_TIMEOUT_S,
        )
    except Exception as exc:  # noqa: BLE001
        logger.warning(
            "enqueue_job: PENDING row not written for job_id=%s (%s: %s); "
            "the worker will create it", job_id, type(exc).__name__, exc,
        )


# ── Reading ───────────────────────────────────────────────────────────────────

def _job_dict(**values: Any) -> dict:
    """A job with every API field present, in a fixed order."""
    fields = (
        "id", "source_id", "target_table", "status", "terminal_status", "terminal_reason",
        "enqueued_at", "started_at", "completed_at", "worker_id", "attempt",
        "current_node", "nodes", "result",
    )
    return {f: values.get(f) for f in fields} | {
        "nodes": values.get("nodes") or [],
        "max_attempts": settings.job_max_attempts,
    }


def job_from_row(row: dict) -> dict:
    """An ``ingestion_jobs`` row as an API job: no attempt or node progress there."""
    for field in ("enqueued_at", "started_at", "completed_at"):
        if row[field] is not None:
            row[field] = row[field].astimezone(timezone.utc).isoformat()
    return _job_dict(**row)


async def _get_from_redis(job_id: str) -> dict | None:
    async with get_redis().pipeline(transaction=True) as pipe:
        pipe.get(job_key(job_id, "status"))
        pipe.hgetall(job_key(job_id, "meta"))
        pipe.get(job_key(job_id, "progress"))
        pipe.get(job_key(job_id, "result"))
        status, meta, progress_raw, result_raw = await asyncio.wait_for(
            pipe.execute(), timeout=REDIS_OP_TIMEOUT_S
        )
    if status is None or not meta:
        return None
    progress = json.loads(progress_raw) if progress_raw else {}
    result = json.loads(result_raw) if result_raw else None
    outcome = result or {}
    return _job_dict(
        id=job_id,
        status=status,
        source_id=meta.get("source_id"),
        target_table=meta.get("target_table"),
        enqueued_at=meta.get("enqueued_at"),
        started_at=meta.get("started_at"),
        completed_at=meta.get("completed_at"),
        worker_id=meta.get("worker_id"),
        attempt=int(meta["attempt"]) if meta.get("attempt") else None,
        terminal_status=outcome.get("terminal_status"),
        terminal_reason=outcome.get("terminal_reason"),
        current_node=progress.get("current_node") if status == "RUNNING" else None,
        nodes=progress.get("nodes"),
        result=result,
    )


async def _get_from_db(job_id: str) -> dict | None:
    row = await asyncio.wait_for(ingestion_jobs.fetch(job_id), timeout=_ROW_FETCH_TIMEOUT_S)
    return None if row is None else job_from_row(row)


async def get_job(job_id: str) -> dict | None:
    """The job from Redis, else from ``ingestion_jobs`` (no attempt or node progress there).

    None if unknown.  Raises ``JobStoreUnavailable`` if it cannot tell.
    """
    if _JOB_ID_PATTERN.fullmatch(job_id) is None:
        return None
    try:
        job = await _get_from_redis(job_id)
        if job is not None:
            return job
    except Exception as exc:  # noqa: BLE001 — fall back to the table
        logger.warning("get_job: Redis lookup failed (%s: %s)", type(exc).__name__, exc)
    try:
        return await _get_from_db(job_id)
    except Exception as exc:  # noqa: BLE001
        logger.warning("get_job: DB lookup failed (%s: %s)", type(exc).__name__, exc)
        raise JobStoreUnavailable(job_id) from exc


async def wait_for_job(job_id: str, timeout_s: float) -> dict | None:
    """Poll until the job is terminal and return it, or None after *timeout_s*.

    Lookup failures are treated as "not finished yet": the job runs on regardless.
    """
    deadline = time.monotonic() + timeout_s
    interval = 0.05
    while True:
        try:
            job = await get_job(job_id)
            if job is not None and job["status"] in TERMINAL_STATUSES:
                return job
        except JobStoreUnavailable:
            pass
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            return None
        await asyncio.sleep(min(interval, remaining))
        interval = min(interval * 1.5, 0.5)

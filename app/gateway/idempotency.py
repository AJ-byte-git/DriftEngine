"""
app/gateway/idempotency.py
──────────────────────────
Two independent kinds of deduplication (plan.md § Layer 2 — Idempotency).

Part B — request dedup (client-supplied ``X-Idempotency-Key``): ``request_dedup``
-------------------------------------------------------------------------------
Lets a client retry an HTTP request without processing the payload twice.  The
server cannot tell a retry from a second legitimate event; only the client can,
so dedup applies only when the client sends a key.

Redis key ``idempotency:req:{source_id}:{key}`` (scoped **per source**, so two
sources may use the same key text).  The key must be 1–255 printable ASCII
characters, otherwise HTTP 400.  The request hash is
``sha256(json({"source_id", "table", "payload"}, sort_keys=True))``.

::

    first request   SET key {"state":"in_flight","req_hash":…,"token":…} NX EX inflight_ttl
    enqueued        {"state":"enqueued","req_hash":…,"job_id":…}  EX req_ttl
    ───────────────────────────────────────────────────────────────────────────────────────
    marker in flight                        → 409 + Retry-After: 1   (still being enqueued)
    enqueued, same hash                     → replay: the same job_id
    enqueued, different hash                → 422  (key reused with a different request)
    enqueued, same hash, job is CRASHED     → the key is claimed again and a new job runs

The record holds only the **job_id**, never a response body, so ``/ingest`` and
``/ingest/sync`` can share a key: each builds its own response shape from the job.

The marker becomes the ``enqueued`` record inside the enqueue script
(``app.queue.jobs``), atomically with the job itself.  If the request is rejected
before that, the caller deletes the marker (``release``).

The claim is one Lua script (atomic ``SET NX`` + read of the existing value);
``release`` and the enqueue script only touch the marker if it still carries *our*
token, so a marker that expired and was re-claimed by another request is never
clobbered.  If Redis is unreachable, dedup is skipped with a WARNING; the enqueue
step then fails, so nothing is processed twice.

Part A — DDL dedup (server-side, automatic): ``ddl_dedup`` / ``ddl_dedup_store``
-------------------------------------------------------------------------------
Caches the *generated* ``DDLProposal`` list so an identical drift event need not
run rule/LLM generation again.  Key
``idempotency:ddl:{sha256(source_id, target_table, drift_fingerprint)}`` where
``drift_fingerprint = sorted((column, drift_type, inferred_pg_type))`` over the
drifting items (``NO_DRIFT`` items are not schema changes and are left out).  It
fingerprints *what changed in the schema*, never the data, so two legitimate
records with identical values are both inserted.

- Read by ``ddl_node`` (a hit replaces generation only).
- Written by ``execution_node`` **after** ``run_all_ddl`` committed.
- **Never** a reason to skip validation or execution: a cached proposal goes through
  ``validation_node`` and ``execution_node`` exactly like a fresh one.
- Not used when the drift contains a ``TYPE_CONFLICT`` (those proposals always
  require human review, and the shadow-column guard handles repeats), and never
  stores a proposal that ``requires_human_review``.  See ``ddl_cacheable``.
- TTL ``idempotency_ddl_ttl_s`` (1 h).  Fail-open when Redis is unreachable.
"""

from __future__ import annotations

import asyncio
import dataclasses
import hashlib
import json
import logging
import re
import uuid
from typing import Any

from fastapi import HTTPException, status

from app.agent.rule_engine import DDLProposal
from app.cache import get_redis
from app.config import settings
from app.gateway import REDIS_OP_TIMEOUT_S, warn_redis_unavailable
from app.inspector.drift import DriftReport, DriftType
from app.queue.jobs import IdempotencyClaim, job_key

logger = logging.getLogger(__name__)

IDEMPOTENCY_KEY_PATTERN = re.compile(r"[\x20-\x7e]{1,255}")  # printable ASCII
REPLAY_HEADER = "Idempotent-Replayed"


# ═══════════════════════════════════════════════════════════════════════════════
# Part B — request dedup
# ═══════════════════════════════════════════════════════════════════════════════

# KEYS[1] = idempotency key; ARGV[1] = in-flight marker JSON, ARGV[2] = TTL seconds.
# Returns "CLAIMED" when the marker was set, otherwise the existing value.
_CLAIM_LUA = """
if redis.call('SET', KEYS[1], ARGV[1], 'NX', 'EX', ARGV[2]) then
  return 'CLAIMED'
end
return redis.call('GET', KEYS[1])
"""

# KEYS[1]; ARGV[1] = the record we read, ARGV[2] = in-flight marker JSON, ARGV[3] = TTL.
# Re-claims the key if it still holds that record.
_TAKE_OVER_LUA = """
if redis.call('GET', KEYS[1]) == ARGV[1] then
  redis.call('SET', KEYS[1], ARGV[2], 'EX', ARGV[3])
  return 1
end
return 0
"""

# KEYS[1]; ARGV[1] = our token.  Deletes the key only if it is still our marker.
_RELEASE_LUA = """
local cur = redis.call('GET', KEYS[1])
if cur then
  local ok, d = pcall(cjson.decode, cur)
  if ok and type(d) == 'table' and d['token'] == ARGV[1] then
    redis.call('DEL', KEYS[1])
    return 1
  end
end
return 0
"""


def validate_idempotency_key(value: str) -> str:
    """1–255 printable ASCII characters, else HTTP 400."""
    if IDEMPOTENCY_KEY_PATTERN.fullmatch(value) is None:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail="X-Idempotency-Key must be 1-255 printable ASCII characters.",
        )
    return value


def request_hash(source_id: str, table: str, payload: dict) -> str:
    """sha256 of the canonical request (sorted-key JSON of source_id, table, payload)."""
    canonical = json.dumps(
        {"source_id": source_id, "table": table, "payload": payload},
        sort_keys=True,
        separators=(",", ":"),
        default=str,
    )
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def request_key(source_id: str, key: str) -> str:
    """``idempotency:req:{source_id}:{key}``."""
    return f"idempotency:req:{source_id}:{key}"


class RequestDedup:
    """Handle returned by ``request_dedup``.

    - ``replay_job_id`` is set when this request was already enqueued: use that job.
    - ``claim`` is set when this request holds the in-flight marker; the caller must
      pass it to ``enqueue_job`` or call ``release``.
    - Neither is set when no key was sent or Redis is unavailable.
    """

    def __init__(
        self, claim: IdempotencyClaim | None = None, replay_job_id: str | None = None
    ) -> None:
        self.claim = claim
        self.replay_job_id = replay_job_id

    @property
    def active(self) -> bool:
        return self.claim is not None

    async def release(self) -> None:
        """Delete the in-flight marker (if still ours).  Never raises."""
        if self.claim is None:
            return
        try:
            await _eval(_RELEASE_LUA, self.claim.redis_key, [self.claim.token])
        except asyncio.CancelledError:
            raise
        except Exception as exc:  # noqa: BLE001 — the marker expires on its own
            warn_redis_unavailable("idempotency", "release", exc)


async def _eval(lua: str, key: str, args: list[Any]) -> Any:
    script = get_redis().register_script(lua)
    return await asyncio.wait_for(script(keys=[key], args=args), timeout=REDIS_OP_TIMEOUT_S)


def _in_flight_error() -> HTTPException:
    return HTTPException(
        status_code=status.HTTP_409_CONFLICT,
        detail="A request with this idempotency key is still being processed.",
        headers={"Retry-After": "1"},
    )


async def request_dedup(
    source_id: str,
    idempotency_key: str | None,
    table: str,
    payload: dict,
) -> RequestDedup:
    """Claim *idempotency_key* for this request, or resolve it to the existing job.

    Returns an empty handle when no key was sent or Redis is unavailable.
    Raises HTTPException: 400 (invalid key), 409 (same key being enqueued right now,
    with ``Retry-After: 1``), 422 (key reused with a different request).
    """
    if idempotency_key is None:
        return RequestDedup()
    validate_idempotency_key(idempotency_key)

    redis_key = request_key(source_id, idempotency_key)
    req_hash = request_hash(source_id, table, payload)
    claim = IdempotencyClaim(redis_key=redis_key, token=uuid.uuid4().hex, req_hash=req_hash)
    marker = json.dumps({"state": "in_flight", "req_hash": req_hash, "token": claim.token})
    ttl = settings.idempotency_inflight_ttl_s

    try:
        existing = await _eval(_CLAIM_LUA, redis_key, [marker, ttl])
        if existing == "CLAIMED":
            return RequestDedup(claim=claim)

        try:
            record = json.loads(existing)
            state, stored_hash = record["state"], record["req_hash"]
            job_id = record["job_id"] if state == "enqueued" else None
        except (TypeError, ValueError, KeyError):
            logger.warning("idempotency: unreadable record under %s — skipping dedup", redis_key)
            return RequestDedup()

        if state == "in_flight":
            raise _in_flight_error()
        if state != "enqueued":
            logger.warning("idempotency: unknown state %r under %s — skipping dedup", state, redis_key)
            return RequestDedup()
        if stored_hash != req_hash:
            raise HTTPException(
                status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
                detail="Idempotency key was already used with a different request.",
            )

        # CRASHED means the job never got an outcome; a retry is a request to run it again.
        job_status = await asyncio.wait_for(
            get_redis().get(job_key(job_id, "status")), timeout=REDIS_OP_TIMEOUT_S
        )
        if job_status == "CRASHED":
            if await _eval(_TAKE_OVER_LUA, redis_key, [existing, marker, ttl]):
                return RequestDedup(claim=claim)
            raise _in_flight_error()      # another retry took it over first
        return RequestDedup(replay_job_id=job_id)
    except (asyncio.CancelledError, HTTPException):
        raise
    except Exception as exc:  # noqa: BLE001 — fail-open; the enqueue step will reject
        warn_redis_unavailable("idempotency", "claim", exc)
        return RequestDedup()


# ═══════════════════════════════════════════════════════════════════════════════
# Part A — DDL dedup
# ═══════════════════════════════════════════════════════════════════════════════

def drift_fingerprint(report: DriftReport) -> list[tuple[str, str, str]]:
    """``sorted((column, drift_type, inferred_pg_type))`` over the drifting items."""
    return sorted(
        (i.column_name, i.drift_type.value, i.inferred_pg_type or "")
        for i in report.drift_items
        if i.drift_type != DriftType.NO_DRIFT
    )


def ddl_key(source_id: str, target_table: str, report: DriftReport) -> str:
    """``idempotency:ddl:{sha256(source_id + target_table + drift_fingerprint)}``."""
    material = json.dumps(
        [source_id, target_table, drift_fingerprint(report)], separators=(",", ":")
    )
    return f"idempotency:ddl:{hashlib.sha256(material.encode('utf-8')).hexdigest()}"


def ddl_cacheable(report: DriftReport) -> bool:
    """True if this drift may use the DDL cache: some drift, and no ``TYPE_CONFLICT``."""
    types = {i.drift_type for i in report.drift_items} - {DriftType.NO_DRIFT}
    return bool(types) and DriftType.TYPE_CONFLICT not in types


def _expected_columns(report: DriftReport) -> set[str]:
    return {i.column_name for i in report.drift_items if i.drift_type != DriftType.NO_DRIFT}


async def ddl_dedup(
    source_id: str, target_table: str, report: DriftReport
) -> list[DDLProposal] | None:
    """Return the cached ``DDLProposal`` list for this drift event, or None (miss).

    A hit only replaces proposal *generation*; the caller still validates and
    executes the proposals.  None on a miss, when the drift is not cacheable,
    when the cached entry does not match this drift, or when Redis is unavailable.
    """
    if not ddl_cacheable(report):
        return None
    try:
        raw = await asyncio.wait_for(
            get_redis().get(ddl_key(source_id, target_table, report)),
            timeout=REDIS_OP_TIMEOUT_S,
        )
    except asyncio.CancelledError:
        raise
    except Exception as exc:  # noqa: BLE001 — fail-open
        warn_redis_unavailable("ddl_dedup", "get", exc)
        return None
    if raw is None:
        return None

    try:
        proposals = [DDLProposal(**p) for p in json.loads(raw)]
    except (TypeError, ValueError) as exc:
        logger.warning("ddl_dedup: unreadable cache entry (%s) — ignoring", exc)
        return None

    # Defensive: the entry must cover exactly this drift's columns on this table.
    if (
        not proposals
        or {p.column_name for p in proposals} != _expected_columns(report)
        or any(p.target_table != target_table or p.requires_human_review for p in proposals)
    ):
        logger.warning("ddl_dedup: cache entry does not match the drift — ignoring")
        return None
    return proposals


async def ddl_dedup_store(
    source_id: str,
    target_table: str,
    report: DriftReport,
    proposals: list[DDLProposal],
) -> None:
    """Cache *proposals* for this drift event.  Call only after the DDL has committed.

    Skipped when the drift is not cacheable or any proposal requires human review.
    Never raises.
    """
    if (
        not proposals
        or not ddl_cacheable(report)
        or any(p.requires_human_review for p in proposals)
    ):
        return
    try:
        await asyncio.wait_for(
            get_redis().set(
                ddl_key(source_id, target_table, report),
                json.dumps([dataclasses.asdict(p) for p in proposals], default=str),
                ex=settings.idempotency_ddl_ttl_s,
            ),
            timeout=REDIS_OP_TIMEOUT_S,
        )
    except asyncio.CancelledError:
        raise
    except Exception as exc:  # noqa: BLE001 — fail-open
        warn_redis_unavailable("ddl_dedup", "set", exc)

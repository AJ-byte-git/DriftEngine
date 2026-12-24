"""
tests/test_gateway.py
─────────────────────
Extended-architecture Phase 2: app/gateway — rate limiter, request/DDL
idempotency, backpressure — plus app/queue/streams.py.

Redis is real: the driftengine container on localhost:6380, DB 15 (the autouse
fixture in conftest.py points settings.redis_url there and flushes it per test).
A Redis outage is simulated with an unreachable URL (localhost:1) — no container
is ever stopped.  The DDL-dedup graph tests use etl_test on localhost:5433; no
real LLM or embedding API is called.
"""

from __future__ import annotations

import asyncio
import json
import logging
import math
from unittest.mock import AsyncMock
from uuid import uuid4

import psycopg
import pytest
from fastapi import HTTPException

from app import cache, gateway
from app.agent import llm_agent
from app.agent.rule_engine import DDLProposal
from app.cache import get_redis
from app.config import settings
from app.db import ingestion_jobs
from app.gateway import idempotency
from app.gateway.backpressure import check_backpressure, get_queue_depth, get_queue_stats
from app.gateway.idempotency import (
    ddl_cacheable,
    ddl_dedup,
    ddl_dedup_store,
    ddl_key,
    drift_fingerprint,
    request_dedup,
    request_hash,
)
from app.gateway.rate_limiter import check_rate_limit
from app.graph.nodes import ddl_node as ddl_node_mod
from app.graph.nodes import execution_node as execution_node_mod
from app.graph import supervisor
from app.inspector.drift import DriftItem, DriftReport, DriftType
from app.queue.jobs import IdempotencyLostError, enqueue_job
from app.queue.streams import (
    CONSUMER_GROUP,
    STREAM_PREFIX,
    worker_stream_name,
    worker_stream_names,
)
from app.semantic import embeddings

from tests.conftest import MOCK_EMBED_VECTOR
from tests.test_connectivity_guard import (  # noqa: F401 — live_primary is a fixture
    _PLAIN_DSN,
    _bootstrap,
    _cleanup_table,
    _state,
    live_primary,
)
from tests.test_resilience import _force_open

UNREACHABLE_REDIS = "redis://localhost:1/0"


# ═══════════════════════════════════════════════════════════════════════════════
# Helpers / fixtures
# ═══════════════════════════════════════════════════════════════════════════════

@pytest.fixture(autouse=True)
def _reset_gateway_warning_state():
    gateway._last_warning.clear()
    yield
    gateway._last_warning.clear()


@pytest.fixture
def redis_down(monkeypatch):
    """Point the app at an unreachable Redis (connection refused)."""
    monkeypatch.setattr(settings, "redis_url", UNREACHABLE_REDIS)
    cache._client = None
    yield
    cache._client = None


async def _redis_now() -> float:
    sec, usec = await get_redis().time()
    return sec + usec / 1_000_000


async def _wait_for_safe_window(window_s: int, needed_s: float = 2.0) -> None:
    """Sleep past a fixed-window boundary if fewer than *needed_s* seconds remain,
    so a test's burst of requests cannot straddle two windows."""
    now = await _redis_now()
    remaining = window_s - (now % window_s)
    if remaining < needed_s:
        await asyncio.sleep(remaining + 0.05)


def _http_error(exc_info) -> HTTPException:
    return exc_info.value


# ═══════════════════════════════════════════════════════════════════════════════
# Streams (shared with B3)
# ═══════════════════════════════════════════════════════════════════════════════

class TestStreams:

    def test_constants(self):
        assert STREAM_PREFIX == "ingestion_jobs"
        assert CONSUMER_GROUP == "drift-workers"

    def test_default_names(self):
        assert worker_stream_names() == [
            "ingestion_jobs:worker-0", "ingestion_jobs:worker-1",
            "ingestion_jobs:worker-2", "ingestion_jobs:worker-3",
        ]

    def test_follows_worker_count(self, monkeypatch):
        monkeypatch.setattr(settings, "worker_count", 2)
        assert worker_stream_names() == ["ingestion_jobs:worker-0", "ingestion_jobs:worker-1"]
        monkeypatch.setattr(settings, "worker_count", 7)
        assert len(worker_stream_names()) == 7
        assert worker_stream_names()[-1] == "ingestion_jobs:worker-6"

    def test_single_name_helper(self):
        assert worker_stream_name(3) == "ingestion_jobs:worker-3"


# ═══════════════════════════════════════════════════════════════════════════════
# Rate limiter
# ═══════════════════════════════════════════════════════════════════════════════

class TestRateLimiter:

    async def test_burst_21st_request_in_10s_is_429(self, monkeypatch):
        monkeypatch.setattr(settings, "rate_limit_per_minute", 10_000)  # isolate the burst window
        await _wait_for_safe_window(10)
        for _ in range(20):
            await check_rate_limit("src")
        with pytest.raises(HTTPException) as exc:
            await check_rate_limit("src")
        err = _http_error(exc)
        assert err.status_code == 429
        retry_after = int(err.headers["Retry-After"])
        assert 1 <= retry_after <= 10
        # Retry-After is the time left in the current 10 s bucket (± rounding).
        remaining = 10 - (await _redis_now() % 10)
        assert abs(retry_after - math.ceil(remaining)) <= 1
        assert "20 requests per 10 seconds" in err.detail

    async def test_minute_101st_request_is_429(self, monkeypatch):
        monkeypatch.setattr(settings, "rate_limit_burst", 10_000)  # isolate the minute window
        await _wait_for_safe_window(60, needed_s=5.0)
        for _ in range(100):
            await check_rate_limit("src")
        with pytest.raises(HTTPException) as exc:
            await check_rate_limit("src")
        err = _http_error(exc)
        assert err.status_code == 429
        assert 1 <= int(err.headers["Retry-After"]) <= 60
        assert "100 requests per minute" in err.detail

    async def test_lowered_minute_limit(self, monkeypatch):
        monkeypatch.setattr(settings, "rate_limit_per_minute", 5)
        monkeypatch.setattr(settings, "rate_limit_burst", 1000)
        await _wait_for_safe_window(60, needed_s=3.0)
        for _ in range(5):
            await check_rate_limit("src")
        with pytest.raises(HTTPException) as exc:
            await check_rate_limit("src")
        assert exc.value.status_code == 429

    async def test_sources_are_independent(self):
        await _wait_for_safe_window(10)
        for _ in range(20):
            await check_rate_limit("a")
        with pytest.raises(HTTPException):
            await check_rate_limit("a")
        for _ in range(20):          # b has its own budget
            await check_rate_limit("b")
        with pytest.raises(HTTPException):
            await check_rate_limit("b")

    async def test_rejected_requests_do_not_consume_budget(self, monkeypatch):
        monkeypatch.setattr(settings, "rate_limit_burst", 3)
        await _wait_for_safe_window(10)
        for _ in range(3):
            await check_rate_limit("src")
        for _ in range(5):
            with pytest.raises(HTTPException):
                await check_rate_limit("src")
        redis = get_redis()
        (m_key,) = await redis.keys("ratelimit:src:m:*")
        (b_key,) = await redis.keys("ratelimit:src:b:*")
        assert await redis.get(m_key) == "3"   # not 8
        assert await redis.get(b_key) == "3"

    async def test_burst_rejection_does_not_count_in_minute_window(self, monkeypatch):
        """Atomic pair: a request refused by the burst window is not counted by the minute window."""
        monkeypatch.setattr(settings, "rate_limit_burst", 2)
        await _wait_for_safe_window(10)
        await check_rate_limit("src")
        await check_rate_limit("src")
        with pytest.raises(HTTPException):
            await check_rate_limit("src")
        (m_key,) = await get_redis().keys("ratelimit:src:m:*")
        assert await get_redis().get(m_key) == "2"

    async def test_both_windows_full_uses_the_longer_wait(self, monkeypatch):
        monkeypatch.setattr(settings, "rate_limit_per_minute", 2)
        monkeypatch.setattr(settings, "rate_limit_burst", 2)
        await _wait_for_safe_window(10)
        await check_rate_limit("src")
        await check_rate_limit("src")
        with pytest.raises(HTTPException) as exc:
            await check_rate_limit("src")
        err = _http_error(exc)
        assert "per minute" in err.detail and "per 10 seconds" in err.detail
        remaining_minute = 60 - (await _redis_now() % 60)
        assert abs(int(err.headers["Retry-After"]) - math.ceil(remaining_minute)) <= 1

    async def test_key_names_and_expiry_at_window_boundary(self):
        await _wait_for_safe_window(10)
        await check_rate_limit("src")
        redis = get_redis()
        (m_key,) = await redis.keys("ratelimit:src:m:*")
        (b_key,) = await redis.keys("ratelimit:src:b:*")
        minute = int(m_key.rsplit(":", 1)[1])
        bucket = int(b_key.rsplit(":", 1)[1])
        assert m_key == f"ratelimit:src:m:{minute}"
        assert b_key == f"ratelimit:src:b:{bucket}"
        # EXPIREAT = the end of the window the key counts.
        assert await redis.expiretime(m_key) == (minute + 1) * 60
        assert await redis.expiretime(b_key) == (bucket + 1) * 10
        # (epoch_minute = epoch // 60 and epoch_bucket = epoch // 10)
        assert abs(minute * 60 - await _redis_now()) < 61
        assert abs(bucket * 10 - await _redis_now()) < 11

    async def test_burst_window_is_configurable(self, monkeypatch):
        monkeypatch.setattr(settings, "rate_limit_burst_window_s", 5)
        await check_rate_limit("src")
        (b_key,) = await get_redis().keys("ratelimit:src:b:*")
        bucket = int(b_key.rsplit(":", 1)[1])
        assert await get_redis().expiretime(b_key) == (bucket + 1) * 5

    async def test_keys_really_expire(self, monkeypatch):
        monkeypatch.setattr(settings, "rate_limit_burst_window_s", 1)
        await check_rate_limit("src")
        redis = get_redis()
        assert await redis.keys("ratelimit:src:b:*")
        await asyncio.sleep(1.3)
        assert await redis.keys("ratelimit:src:b:*") == []

    async def test_uses_redis_time_not_the_host_clock(self, monkeypatch):
        """The window index comes from Redis TIME: a skewed host clock changes nothing."""
        import time as _time  # noqa: PLC0415
        monkeypatch.setattr(_time, "time", lambda: 1.0)
        await check_rate_limit("src")
        (b_key,) = await get_redis().keys("ratelimit:src:b:*")
        assert int(b_key.rsplit(":", 1)[1]) > 100_000_000

    async def test_fail_open_when_redis_is_unreachable(self, redis_down, caplog):
        with caplog.at_level(logging.WARNING):
            for _ in range(60):  # well past both limits
                await check_rate_limit("src")
        warnings = [r for r in caplog.records
                    if r.levelno == logging.WARNING and "failing open" in r.getMessage()]
        assert len(warnings) == 1, "the WARNING is rate-limited"
        assert "rate_limiter" in warnings[0].getMessage()


# ═══════════════════════════════════════════════════════════════════════════════
# Request idempotency
# ═══════════════════════════════════════════════════════════════════════════════

async def _enqueue(job_id: str, dedup, payload: dict, table: str = "t") -> None:
    """Turn a claimed key into a queued job (the source is only recorded in the job)."""
    await enqueue_job(job_id, "src", table, payload, dedup.claim)


@pytest.fixture
def no_job_row(monkeypatch):
    """These tests are about Redis; skip the ingestion_jobs insert."""
    monkeypatch.setattr(ingestion_jobs, "insert_pending", AsyncMock())


@pytest.mark.usefixtures("no_job_row")
class TestRequestDedup:

    async def test_no_key_is_a_noop(self):
        h = await request_dedup("src", None, "t", {"a": 1})
        assert not h.active and h.replay_job_id is None
        await h.release()
        assert await get_redis().keys("idempotency:*") == []

    @pytest.mark.parametrize(
        "key", ["", "x" * 256, "naïve", "tab\there", "line\nbreak", "\x7f", "ключ", "emoji😀"]
    )
    async def test_invalid_key_is_400(self, key):
        with pytest.raises(HTTPException) as exc:
            await request_dedup("src", key, "t", {"a": 1})
        assert exc.value.status_code == 400

    @pytest.mark.parametrize("key", ["k", "x" * 255, "a b", "uuid-1234_ABC.~!@#$%^&*()", " lead"])
    async def test_valid_keys(self, key):
        h = await request_dedup("src", key, "t", {"a": 1})
        assert h.active
        await h.release()

    async def test_claim_sets_scoped_in_flight_marker(self):
        h = await request_dedup("src", "k1", "t", {"a": 1})
        redis = get_redis()
        assert h.active
        marker = json.loads(await redis.get("idempotency:req:src:k1"))
        assert marker["state"] == "in_flight"
        assert marker["req_hash"] == request_hash("src", "t", {"a": 1})
        ttl = await redis.ttl("idempotency:req:src:k1")
        assert settings.idempotency_inflight_ttl_s - 5 <= ttl <= settings.idempotency_inflight_ttl_s

    async def test_duplicate_in_flight_is_409_with_retry_after(self):
        h = await request_dedup("src", "k1", "t", {"a": 1})
        with pytest.raises(HTTPException) as exc:
            await request_dedup("src", "k1", "t", {"a": 1})
        assert exc.value.status_code == 409
        assert exc.value.headers["Retry-After"] == "1"
        await h.release()

    async def test_enqueued_then_replay(self):
        h = await request_dedup("src", "k1", "t", {"a": 1})
        await _enqueue("job-1", h, {"a": 1})
        redis = get_redis()
        assert json.loads(await redis.get("idempotency:req:src:k1")) == {
            "state": "enqueued",
            "req_hash": request_hash("src", "t", {"a": 1}),
            "job_id": "job-1",
        }
        ttl = await redis.ttl("idempotency:req:src:k1")
        assert settings.idempotency_req_ttl_s - 5 <= ttl <= settings.idempotency_req_ttl_s

        again = await request_dedup("src", "k1", "t", {"a": 1})
        assert not again.active and again.replay_job_id == "job-1"
        await again.release()                    # a no-op: the record stays
        assert await redis.exists("idempotency:req:src:k1") == 1

    async def test_job_state_outlives_the_idempotency_record(self):
        assert settings.job_ttl_s > settings.idempotency_req_ttl_s

    async def test_replay_matches_regardless_of_key_order(self):
        payload = {"a": 1, "b": {"y": 1, "x": 2}}
        await _enqueue("job-1", await request_dedup("src", "k1", "t", payload), payload)
        again = await request_dedup("src", "k1", "t", {"b": {"x": 2, "y": 1}, "a": 1})
        assert again.replay_job_id == "job-1"

    @pytest.mark.parametrize(
        ("table", "payload"),
        [("t", {"a": 2}), ("t", {"a": 1, "b": 2}), ("other", {"a": 1}), ("t", {"a": "1"})],
    )
    async def test_same_key_different_request_is_422(self, table, payload):
        await _enqueue("job-1", await request_dedup("src", "k1", "t", {"a": 1}), {"a": 1})
        with pytest.raises(HTTPException) as exc:
            await request_dedup("src", "k1", table, payload)
        assert exc.value.status_code == 422
        assert "different request" in exc.value.detail

    async def test_key_is_scoped_by_source(self):
        a = await request_dedup("src-a", "same-key", "t", {"a": 1})
        b = await request_dedup("src-b", "same-key", "t", {"a": 2})  # no 409, no 422
        assert a.active and b.active
        await _enqueue("job-a", a, {"a": 1})
        await _enqueue("job-b", b, {"a": 2})
        assert (await request_dedup("src-a", "same-key", "t", {"a": 1})).replay_job_id == "job-a"
        assert (await request_dedup("src-b", "same-key", "t", {"a": 2})).replay_job_id == "job-b"
        assert sorted(await get_redis().keys("idempotency:req:*")) == [
            "idempotency:req:src-a:same-key", "idempotency:req:src-b:same-key",
        ]

    @pytest.mark.parametrize("job_status", ["PENDING", "RUNNING", "SUCCESS", "FAILED"])
    async def test_every_other_job_status_is_replayed(self, job_status):
        await _enqueue("job-1", await request_dedup("src", "k1", "t", {"a": 1}), {"a": 1})
        await get_redis().set("job:job-1:status", job_status)
        assert (await request_dedup("src", "k1", "t", {"a": 1})).replay_job_id == "job-1"

    async def test_crashed_job_frees_the_key_for_exactly_one_retry(self):
        await _enqueue("job-1", await request_dedup("src", "k1", "t", {"a": 1}), {"a": 1})
        await get_redis().set("job:job-1:status", "CRASHED")
        results = await asyncio.gather(
            *(request_dedup("src", "k1", "t", {"a": 1}) for _ in range(6)),
            return_exceptions=True,
        )
        winners = [r for r in results if not isinstance(r, Exception)]
        assert len(winners) == 1 and winners[0].active
        assert all(e.status_code == 409 for e in results if isinstance(e, Exception))
        await _enqueue("job-2", winners[0], {"a": 1})
        assert (await request_dedup("src", "k1", "t", {"a": 1})).replay_job_id == "job-2"

    async def test_release_clears_the_marker(self):
        h = await request_dedup("src", "k1", "t", {"a": 1})
        await h.release()
        assert await get_redis().exists("idempotency:req:src:k1") == 0
        assert (await request_dedup("src", "k1", "t", {"a": 1})).active

    async def test_stale_handle_never_touches_somebody_elses_marker(self):
        redis = get_redis()
        a = await request_dedup("src", "k1", "t", {"a": 1})
        # A's marker "expires"; B claims the key.
        await redis.delete("idempotency:req:src:k1")
        b = await request_dedup("src", "k1", "t", {"a": 1})
        await a.release()                      # stale handle
        assert await redis.exists("idempotency:req:src:k1") == 1
        with pytest.raises(IdempotencyLostError):   # must not enqueue either
            await _enqueue("job-a", a, {"a": 1})
        assert await get_queue_depth() == 0
        await _enqueue("job-b", b, {"a": 1})
        assert (await request_dedup("src", "k1", "t", {"a": 1})).replay_job_id == "job-b"

    async def test_concurrent_duplicates_exactly_one_wins(self):
        results = await asyncio.gather(
            *(request_dedup("src", "k1", "t", {"a": 1}) for _ in range(8)),
            return_exceptions=True,
        )
        winners = [r for r in results if not isinstance(r, Exception)]
        losers = [r for r in results if isinstance(r, HTTPException)]
        assert len(winners) == 1 and winners[0].active
        assert len(losers) == 7 and all(e.status_code == 409 for e in losers)

    async def test_fail_open_when_redis_is_unreachable(self, redis_down, caplog):
        with caplog.at_level(logging.WARNING):
            h = await request_dedup("src", "k1", "t", {"a": 1})
            assert not h.active and h.replay_job_id is None
            await h.release()                     # no-op, never raises
        assert any("failing open" in r.getMessage() for r in caplog.records)

    async def test_redis_dying_after_claim_does_not_raise(self, monkeypatch):
        h = await request_dedup("src", "k1", "t", {"a": 1})
        assert h.active
        monkeypatch.setattr(settings, "redis_url", UNREACHABLE_REDIS)
        cache._client = None
        await h.release()

    async def test_unreadable_record_is_skipped(self):
        await get_redis().set("idempotency:req:src:k1", "not json")
        h = await request_dedup("src", "k1", "t", {"a": 1})
        assert not h.active and h.replay_job_id is None

    def test_request_hash_is_canonical(self):
        assert request_hash("s", "t", {"a": 1, "b": 2}) == request_hash("s", "t", {"b": 2, "a": 1})
        assert request_hash("s", "t", {"a": 1}) != request_hash("s2", "t", {"a": 1})
        assert request_hash("s", "t", {"a": 1}) != request_hash("s", "t2", {"a": 1})
        assert len(request_hash("s", "t", {})) == 64


# ═══════════════════════════════════════════════════════════════════════════════
# DDL dedup — unit
# ═══════════════════════════════════════════════════════════════════════════════

def _item(col, drift=DriftType.NEW_SCALAR, inferred="BIGINT", existing=None) -> DriftItem:
    return DriftItem(column_name=col, drift_type=drift, inferred_pg_type=inferred,
                     existing_pg_type=existing)


def _report(*items, table="t") -> DriftReport:
    return DriftReport(target_table=table, drift_items=list(items))


def _proposal(col, table="t", ddl=None, review=False, llm=False) -> DDLProposal:
    return DDLProposal(
        ddl_statement=ddl or f"ALTER TABLE {table} ADD COLUMN {col} BIGINT",
        drift_type_label="ADDITIVE_SCALAR", llm_generated=llm,
        requires_human_review=review, rag_context_used=[], column_name=col, target_table=table,
    )


class TestDDLDedupUnit:

    def test_fingerprint_is_sorted_and_ignores_no_drift(self):
        r1 = _report(_item("b"), _item("a", DriftType.TYPE_WIDENING, "TEXT"),
                     _item("keep", DriftType.NO_DRIFT, None))
        r2 = _report(_item("a", DriftType.TYPE_WIDENING, "TEXT"), _item("b"))
        assert drift_fingerprint(r1) == drift_fingerprint(r2) == [
            ("a", "TYPE_WIDENING", "TEXT"), ("b", "NEW_SCALAR", "BIGINT"),
        ]

    def test_key_depends_on_source_table_and_fingerprint(self):
        r = _report(_item("a"))
        k = ddl_key("s", "t", r)
        assert k.startswith("idempotency:ddl:") and len(k) == len("idempotency:ddl:") + 64
        assert k == ddl_key("s", "t", _report(_item("a"), _item("x", DriftType.NO_DRIFT, None)))
        assert k != ddl_key("s2", "t", r)
        assert k != ddl_key("s", "t2", r)
        assert k != ddl_key("s", "t", _report(_item("a", inferred="TEXT")))
        assert k != ddl_key("s", "t", _report(_item("a", DriftType.NEW_NESTED, "JSONB")))
        assert k != ddl_key("s", "t", _report(_item("b")))
        # boundary-safe: ("ab","c") ≠ ("a","bc")
        assert ddl_key("ab", "c", r) != ddl_key("a", "bc", r)

    def test_value_changes_do_not_change_the_key(self):
        a = _report(DriftItem("a", DriftType.NEW_SCALAR, "BIGINT", None, value_sample="1"))
        b = _report(DriftItem("a", DriftType.NEW_SCALAR, "BIGINT", None, value_sample="999"))
        assert ddl_key("s", "t", a) == ddl_key("s", "t", b)

    def test_cacheable(self):
        assert ddl_cacheable(_report(_item("a")))
        assert ddl_cacheable(_report(_item("a", DriftType.NEW_NESTED, "JSONB")))
        assert not ddl_cacheable(_report(_item("a", DriftType.NO_DRIFT, None)))
        assert not ddl_cacheable(_report())
        assert not ddl_cacheable(_report(_item("a"), _item("b", DriftType.TYPE_CONFLICT, "TEXT")))

    async def test_store_and_lookup_roundtrip(self):
        r = _report(_item("a"), _item("b", DriftType.NEW_NESTED, "JSONB"))
        props = [_proposal("a"), _proposal("b", ddl="ALTER TABLE t ADD COLUMN b JSONB", llm=True)]
        assert await ddl_dedup("s", "t", r) is None            # miss
        await ddl_dedup_store("s", "t", r, props)
        got = await ddl_dedup("s", "t", r)
        assert got == props
        ttl = await get_redis().ttl(ddl_key("s", "t", r))
        assert settings.idempotency_ddl_ttl_s - 5 <= ttl <= settings.idempotency_ddl_ttl_s
        assert await ddl_dedup("other-source", "t", r) is None  # keyed by source

    async def test_review_proposals_are_never_stored(self):
        r = _report(_item("a"))
        await ddl_dedup_store("s", "t", r, [_proposal("a", review=True)])
        assert await get_redis().keys("idempotency:ddl:*") == []

    async def test_type_conflict_is_never_stored_or_read(self):
        r = _report(_item("a", DriftType.TYPE_CONFLICT, "TEXT", "bigint"))
        await ddl_dedup_store("s", "t", r, [_proposal("a")])
        assert await get_redis().keys("idempotency:ddl:*") == []
        await get_redis().set(ddl_key("s", "t", r), json.dumps([_proposal("a").__dict__]))
        assert await ddl_dedup("s", "t", r) is None

    async def test_mismatching_entry_is_ignored(self):
        r = _report(_item("a"), _item("b"))
        await get_redis().set(
            ddl_key("s", "t", r), json.dumps([_proposal("a").__dict__])   # covers a only
        )
        assert await ddl_dedup("s", "t", r) is None
        await get_redis().set(ddl_key("s", "t", r), "garbage")
        assert await ddl_dedup("s", "t", r) is None

    async def test_fail_open_when_redis_is_unreachable(self, redis_down):
        r = _report(_item("a"))
        assert await ddl_dedup("s", "t", r) is None
        await ddl_dedup_store("s", "t", r, [_proposal("a")])   # no raise


# ═══════════════════════════════════════════════════════════════════════════════
# DDL dedup — wired into the graph (etl_test on 5433, DB 15)
# ═══════════════════════════════════════════════════════════════════════════════

@pytest.fixture
def fake_embeddings(monkeypatch):
    monkeypatch.setattr(embeddings, "_embed_gemini", AsyncMock(return_value=MOCK_EMBED_VECTOR))


@pytest.fixture
async def table(live_primary, fake_embeddings):
    await _bootstrap(live_primary)
    name = f"gw_{uuid4().hex[:10]}"
    try:
        yield name
    finally:
        await _cleanup_table(name)
        await cache.close_redis()


async def _fetch(sql: str, params: tuple = ()) -> list[tuple]:
    async with await psycopg.AsyncConnection.connect(_PLAIN_DSN, autocommit=True) as conn:
        cur = await conn.execute(sql, params)
        return await cur.fetchall()


async def _exec(sql: str) -> None:
    async with await psycopg.AsyncConnection.connect(_PLAIN_DSN, autocommit=True) as conn:
        await conn.execute(sql)


async def _has_column(table: str, col: str) -> bool:
    rows = await _fetch(
        "SELECT 1 FROM information_schema.columns WHERE table_name=%s AND column_name=%s",
        (table, col),
    )
    return bool(rows)


async def _ddl_keys() -> list[str]:
    return await get_redis().keys("idempotency:ddl:*")


async def _run_graph(table: str, payload: dict, source_id: str = "default") -> dict:
    state = _state(table, payload)
    state["source_id"] = source_id
    return await supervisor.compiled.ainvoke(state)


class TestDDLDedupInGraph:

    async def test_hit_skips_rule_generation_but_still_validates_and_executes(
        self, table, monkeypatch,
    ):
        real_rule = ddl_node_mod.generate_rule_based_ddl
        generated: list[str] = []

        def rule_spy(tbl, item, overrides):
            generated.append(item.column_name)
            return real_rule(tbl, item, overrides)

        monkeypatch.setattr(ddl_node_mod, "generate_rule_based_ddl", rule_spy)

        first = await _run_graph(table, {"note": "x", "label": "y"})
        assert first["terminal_status"] == "SUCCESS"
        assert sorted(generated) == ["label", "note"]
        assert len(await _ddl_keys()) == 1

        # Simulate a schema reset within the cache TTL: the drift reappears.
        await _exec(f"ALTER TABLE {table} DROP COLUMN note, DROP COLUMN label")
        generated.clear()
        validated: list[int] = []
        real_validate = supervisor.validation_node

        async def validation_spy(state):
            validated.append(len(state.get("ddl_proposal") or []))
            return await real_validate(state)

        monkeypatch.setattr(supervisor, "validation_node", validation_spy)
        graph = supervisor.build_graph().compile()

        second = await graph.ainvoke(_state(table, {"note": "x", "label": "y"}))

        assert generated == []                       # generation skipped
        assert validated == [2]                      # validation still ran, on the cached proposals
        assert second["terminal_status"] == "SUCCESS"
        assert await _has_column(table, "note") and await _has_column(table, "label")  # DDL re-executed
        assert len(await _fetch(f"SELECT 1 FROM {table}")) == 2

    async def test_hit_skips_the_llm_for_nested_drift(self, table, monkeypatch):
        groq = AsyncMock(
            return_value=f"```sql\nALTER TABLE {table} ADD COLUMN meta JSONB\n```"
        )
        monkeypatch.setattr(llm_agent, "_call_groq", groq)

        first = await _run_graph(table, {"note": "x", "meta": {"a": 1}})
        assert first["terminal_status"] == "SUCCESS"
        assert groq.await_count == 1
        assert len(await _ddl_keys()) == 1

        await _exec(f"ALTER TABLE {table} DROP COLUMN meta, DROP COLUMN note")
        second = await _run_graph(table, {"note": "x", "meta": {"a": 2}})
        assert second["terminal_status"] == "SUCCESS"
        assert groq.await_count == 1                # no second LLM call
        assert await _has_column(table, "meta")

    async def test_key_is_scoped_by_source(self, table, monkeypatch):
        calls: list[str] = []
        real_rule = ddl_node_mod.generate_rule_based_ddl
        monkeypatch.setattr(
            ddl_node_mod, "generate_rule_based_ddl",
            lambda t, i, o: (calls.append(i.column_name), real_rule(t, i, o))[1],
        )
        await _run_graph(table, {"note": "x"}, source_id="src-a")
        await _exec(f"ALTER TABLE {table} DROP COLUMN note")
        calls.clear()
        await _run_graph(table, {"note": "x"}, source_id="src-b")   # other source: miss
        assert calls == ["note"]
        assert len(await _ddl_keys()) == 2

    async def test_key_written_only_after_the_ddl_committed(self, table, monkeypatch):
        seen: list[tuple[bool, int]] = []
        real_store = execution_node_mod.ddl_dedup_store

        async def store_spy(source_id, tbl, report, proposals):
            # At this moment the DDL must already be visible to another connection.
            seen.append((await _has_column(tbl, "note"), len(await _ddl_keys())))
            await real_store(source_id, tbl, report, proposals)

        monkeypatch.setattr(execution_node_mod, "ddl_dedup_store", store_spy)
        final = await _run_graph(table, {"note": "x"})
        assert final["terminal_status"] == "SUCCESS"
        assert seen == [(True, 0)]                  # committed, and no key yet
        assert len(await _ddl_keys()) == 1

    async def test_no_key_when_validation_rejects_the_ddl(self, table, monkeypatch):
        bad = DDLProposal(
            ddl_statement=f"DROP TABLE {table}", drift_type_label="ADDITIVE_SCALAR",
            llm_generated=False, requires_human_review=False, rag_context_used=[],
            column_name="note", target_table=table,
        )
        monkeypatch.setattr(ddl_node_mod, "generate_rule_based_ddl", lambda t, i, o: bad)
        final = await _run_graph(table, {"note": "x"})
        assert final["terminal_status"] == "PENDING_REVIEW"   # allowlist failure; DDL never ran
        assert await _ddl_keys() == []

    async def test_no_key_when_the_run_ends_in_dlq_before_any_ddl(self, table, monkeypatch):
        await _force_open("groq")
        await _force_open("gemini_llm")
        monkeypatch.setattr(llm_agent, "_call_groq", AsyncMock(side_effect=AssertionError))
        monkeypatch.setattr(llm_agent, "_call_gemini", AsyncMock(side_effect=AssertionError))
        final = await _run_graph(table, {"note": "x", "meta": {"a": 1}})
        assert final["terminal_status"] == "DLQ"
        assert final["terminal_reason"].startswith("LLM_CIRCUIT_OPEN")
        assert await _ddl_keys() == []
        assert not await _has_column(table, "note")

    async def test_type_conflict_never_uses_or_fills_the_cache(self, table, monkeypatch):
        await _exec(
            f"CREATE TABLE {table} (id BIGSERIAL PRIMARY KEY, "
            f"ingested_at TIMESTAMPTZ DEFAULT now(), amount BIGINT)"
        )
        groq = AsyncMock(
            return_value=f"```sql\nALTER TABLE {table} ADD COLUMN amount_shadow TEXT\n```"
        )
        monkeypatch.setattr(llm_agent, "_call_groq", groq)
        first = await _run_graph(table, {"amount": "not-a-number"})
        # The shadow-column DDL commits (status PENDING_REVIEW in the log); the string
        # still cannot be bound to the BIGINT column, so healing ends in DLQ.
        assert first["terminal_status"] == "DLQ"
        assert await _has_column(table, "amount_shadow")
        assert groq.await_count >= 1                # DDL generation (+ the self-heal calls)
        calls_after_first = groq.await_count
        assert await _ddl_keys() == []              # review proposals are not cached
        # The repeat is stopped by the shadow-column guard, not by a cached proposal.
        second = await _run_graph(table, {"amount": "still-not-a-number"})
        assert second["terminal_status"] == "DLQ"
        assert second["terminal_reason"].startswith("SHADOW_COLUMN_EXISTS")
        assert groq.await_count == calls_after_first

    async def test_graph_still_works_without_redis(self, table, redis_down):
        final = await _run_graph(table, {"note": "x"})
        assert final["terminal_status"] == "SUCCESS"
        assert await _has_column(table, "note")


# ═══════════════════════════════════════════════════════════════════════════════
# Backpressure
# ═══════════════════════════════════════════════════════════════════════════════

async def _make_stream(
    stream: str, entries: int, *, group: str | None = CONSUMER_GROUP,
    deliver: int = 0, ack: int = 0,
) -> list[str]:
    """Create *stream* with *entries* entries; optionally a consumer group,
    *deliver* entries delivered to a consumer and *ack* of them acknowledged."""
    redis = get_redis()
    ids = [await redis.xadd(stream, {"n": i}) for i in range(entries)]
    if group is not None:
        await redis.xgroup_create(stream, group, "0")
        if deliver:
            got = await redis.xreadgroup(group, "c1", {stream: ">"}, count=deliver)
            delivered = [e[0] for e in got[0][1]]
            if ack:
                await redis.xack(stream, group, *delivered[:ack])
    return ids


class TestBackpressure:

    async def test_no_streams_is_zero(self):
        assert await get_queue_depth() == 0
        await check_backpressure()   # no raise

    async def test_depth_is_lag_plus_pending_across_streams(self):
        # worker-0: 5 entries; 3 delivered, 1 of them acked  → lag 2 + pending 2 = 4
        await _make_stream("ingestion_jobs:worker-0", 5, deliver=3, ack=1)
        # worker-1: 3 entries, none delivered                → lag 3 + pending 0 = 3
        await _make_stream("ingestion_jobs:worker-1", 3)
        # worker-2: 2 entries, both delivered, none acked    → lag 0 + pending 2 = 2
        await _make_stream("ingestion_jobs:worker-2", 2, deliver=2)
        # worker-3: absent
        assert await get_queue_depth() == 4 + 3 + 2
        # XLEN + XPENDING (A5) would have said (5+2) + (3+0) + (2+2) = 14
        redis = get_redis()
        xlen_plus_pending = 0
        for s in worker_stream_names():
            if await redis.exists(s):
                xlen_plus_pending += await redis.xlen(s) + (await redis.xpending(s, CONSUMER_GROUP))["pending"]
        assert xlen_plus_pending == 14 and await get_queue_depth() == 9

    async def test_delivered_entry_counts_once(self):
        await _make_stream("ingestion_jobs:worker-0", 1, deliver=1)
        assert await get_queue_depth() == 1

    async def test_acked_entries_do_not_count(self):
        await _make_stream("ingestion_jobs:worker-0", 4, deliver=4, ack=4)
        assert await get_queue_depth() == 0

    async def test_missing_stream_and_missing_group_count_zero(self):
        await _make_stream("ingestion_jobs:worker-0", 3, group=None)               # stream, no group
        await _make_stream("ingestion_jobs:worker-1", 3, group="some-other-group")  # wrong group
        assert await get_queue_depth() == 0
        await _make_stream("ingestion_jobs:worker-2", 2)                             # right group
        assert await get_queue_depth() == 2

    async def test_streams_outside_worker_count_are_ignored(self, monkeypatch):
        monkeypatch.setattr(settings, "worker_count", 2)
        await _make_stream("ingestion_jobs:worker-1", 2)
        await _make_stream("ingestion_jobs:worker-2", 50)    # not a worker stream any more
        assert await get_queue_depth() == 2

    async def test_nil_lag_falls_back_to_xlen(self):
        ids = await _make_stream("ingestion_jobs:worker-0", 4, deliver=1)
        await get_redis().xdel("ingestion_jobs:worker-0", ids[2])   # makes Redis report lag = nil
        (info,) = await get_redis().xinfo_groups("ingestion_jobs:worker-0")
        assert info["lag"] is None
        assert await get_queue_depth() == 3     # XLEN (4 - 1 deleted); pending is not added again

    async def test_ack_and_delete_keep_the_depth_exact(self):
        """What the workers do on ACK.  Out of order it makes lag nil; XLEN is then exact."""
        redis, stream = get_redis(), "ingestion_jobs:worker-0"
        ids = await _make_stream(stream, 5, deliver=3)
        for done, left in ((ids[1], 4), (ids[0], 3), (ids[2], 2)):
            await redis.xack(stream, CONSUMER_GROUP, done)
            await redis.xdel(stream, done)
            assert await get_queue_depth() == left
        await redis.xadd(stream, {"n": 9})
        (worker_0, *_) = await get_queue_stats()
        assert worker_0 == {"worker_id": "worker-0", "lag": 3, "pending": 0, "depth": 3, "delayed": 0}

    async def test_delayed_jobs_count_for_admission_but_not_as_depth(self, monkeypatch):
        await get_redis().zadd("ingestion_jobs:worker-1:delayed", {"a": 1, "b": 2, "c": 3})
        assert await get_queue_depth() == 0
        assert [s["delayed"] for s in await get_queue_stats()] == [0, 3, 0, 0]
        monkeypatch.setattr(settings, "max_queue_depth", 2)
        with pytest.raises(HTTPException) as exc:
            await check_backpressure()
        assert exc.value.status_code == 503

    async def test_over_limit_is_503_with_retry_after_30(self, monkeypatch):
        monkeypatch.setattr(settings, "max_queue_depth", 5)
        await _make_stream("ingestion_jobs:worker-0", 4)
        await _make_stream("ingestion_jobs:worker-1", 2)
        with pytest.raises(HTTPException) as exc:
            await check_backpressure()
        assert exc.value.status_code == 503
        assert exc.value.headers["Retry-After"] == "30"
        assert "6" in exc.value.detail and "5" in exc.value.detail

    async def test_exactly_at_the_limit_passes(self, monkeypatch):
        monkeypatch.setattr(settings, "max_queue_depth", 6)
        await _make_stream("ingestion_jobs:worker-0", 4)
        await _make_stream("ingestion_jobs:worker-1", 2)
        await check_backpressure()

    async def test_default_limit_is_500(self):
        assert settings.max_queue_depth == 500

    async def test_fail_open_when_redis_is_unreachable(self, redis_down, caplog):
        with caplog.at_level(logging.WARNING):
            await check_backpressure()
        assert any("backpressure" in r.getMessage() and "failing open" in r.getMessage()
                   for r in caplog.records)

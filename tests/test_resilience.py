"""
tests/test_resilience.py
────────────────────────
Extended-architecture Phase 4 (resilience) tests:

  - app/resilience/retry.py            — backoff, full jitter, what is (not) retried
  - app/resilience/circuit_breaker.py  — state machine on the real Redis (DB 15)
  - breaker wiring into app/agent/llm_agent.py and app/semantic/embeddings.py

Environment:
  Redis : TEST_REDIS_URL (default redis://localhost:6380/15) — the autouse
          `_isolate_redis` fixture in conftest points settings.redis_url there
          and flushes DB 15 before/after every test.  No Redis mocks (A7).
  Postgres (two semantic/memory tests): TEST_POSTGRES_DSN via the `db_conn`
          fixture (rolled back).  No real LLM or embedding API is called.
"""

from __future__ import annotations

import asyncio
import inspect
import logging
import time
from contextlib import asynccontextmanager
from unittest.mock import AsyncMock

import pytest
import pytest_asyncio
from google.api_core import exceptions as gexc

from app import cache
from app.agent import llm_agent
from app.config import settings
from app.graph.nodes import ddl_node as ddl_node_mod
from app.graph.nodes import memory_node as memory_node_mod
from app.graph.nodes import semantic_node as semantic_node_mod
from app.inspector.drift import DriftItem, DriftReport, DriftType
from app.resilience import circuit_breaker as cb
from app.resilience import retry as retry_mod
from app.resilience.circuit_breaker import (
    PROVIDERS,
    CircuitOpenError,
    breaker,
    call_with_breaker,
    get_state,
)
from app.resilience.retry import retry
from app.semantic import embeddings

from tests.conftest import _SYSTEM_TABLE_DDLS, TEST_REDIS_URL


# ═══════════════════════════════════════════════════════════════════════════════
# Helpers / fixtures
# ═══════════════════════════════════════════════════════════════════════════════

class HTTPError(Exception):
    """SDK-style error carrying an HTTP status."""

    def __init__(self, status_code: int):
        super().__init__(f"HTTP {status_code}")
        self.status_code = status_code


class TransientLooking4xx(ConnectionError):
    """A retryable *type* that nonetheless carries a 4xx status → never retried."""

    def __init__(self, status_code: int):
        super().__init__(f"HTTP {status_code}")
        self.status_code = status_code


@pytest.fixture
def sleeps(monkeypatch):
    """Patch asyncio.sleep / time.sleep inside retry.py and record the delays."""
    recorded: list[float] = []

    async def _fake_async_sleep(delay):
        recorded.append(delay)

    def _fake_sleep(delay):
        recorded.append(delay)

    monkeypatch.setattr(retry_mod.asyncio, "sleep", _fake_async_sleep)
    monkeypatch.setattr(retry_mod.time, "sleep", _fake_sleep)
    return recorded


@pytest_asyncio.fixture
async def r15():
    """The app's own Redis client (DB 15 via the autouse fixture), closed in-loop."""
    client = cache.get_redis()
    assert client.connection_pool.connection_kwargs["db"] == 15
    assert ":6379" not in TEST_REDIS_URL
    try:
        yield client
    finally:
        await cache.close_redis()


@pytest.fixture
def fast_breaker(monkeypatch):
    """Short breaker timings for transition tests (threshold stays 5)."""
    monkeypatch.setattr(settings, "circuit_failure_threshold", 5)
    monkeypatch.setattr(settings, "circuit_window_s", 60)
    monkeypatch.setattr(settings, "circuit_cooldown_s", 0.3)
    return settings


async def _fail_once(provider: str, exc: Exception | None = None) -> None:
    with pytest.raises(type(exc) if exc else ConnectionError):
        async with breaker(provider):
            raise exc if exc else ConnectionError(f"{provider} down")


async def _force_open(provider: str) -> None:
    for _ in range(settings.circuit_failure_threshold):
        await _fail_once(provider)
    assert await get_state(provider) == "OPEN"


async def _circuit_keys(client) -> set[str]:
    return set(await client.keys("circuit:*"))


# ═══════════════════════════════════════════════════════════════════════════════
# Retry decorator
# ═══════════════════════════════════════════════════════════════════════════════

class TestRetry:

    async def test_retries_transient_errors_up_to_max(self, sleeps):
        calls = 0

        @retry(retry_on=(ConnectionError,), max_attempts=3, base_delay_s=0.2, max_delay_s=2.0)
        async def flaky():
            nonlocal calls
            calls += 1
            raise ConnectionError("blip")

        with pytest.raises(ConnectionError):
            await flaky()
        assert calls == 3
        assert len(sleeps) == 2

    async def test_returns_after_transient_errors(self, sleeps):
        calls = 0

        @retry(retry_on=(TimeoutError,), max_attempts=3)
        async def flaky():
            nonlocal calls
            calls += 1
            if calls < 3:
                raise TimeoutError("slow")
            return "ok"

        assert await flaky() == "ok"
        assert calls == 3

    async def test_defaults_come_from_settings_at_call_time(self, sleeps, monkeypatch):
        monkeypatch.setattr(settings, "retry_max_attempts", 5)
        calls = 0

        @retry()
        async def flaky():
            nonlocal calls
            calls += 1
            raise ConnectionError("blip")

        with pytest.raises(ConnectionError):
            await flaky()
        assert calls == 5

    @pytest.mark.parametrize("status", [400, 401, 403, 404, 409, 422, 429])
    async def test_never_retries_4xx_even_if_type_is_retryable(self, sleeps, status):
        calls = 0

        @retry(retry_on=(ConnectionError,), max_attempts=5)
        async def call():
            nonlocal calls
            calls += 1
            raise TransientLooking4xx(status)

        with pytest.raises(TransientLooking4xx):
            await call()
        assert calls == 1
        assert sleeps == []

    @pytest.mark.parametrize(
        "exc", [gexc.Unauthenticated("bad key"), gexc.PermissionDenied("no"),
                gexc.InvalidArgument("API key not valid"), gexc.TooManyRequests("slow down")],
    )
    async def test_never_retries_google_4xx(self, sleeps, exc):
        calls = 0

        @retry(retry_on=(Exception,), max_attempts=5)
        async def call():
            nonlocal calls
            calls += 1
            raise exc

        with pytest.raises(type(exc)):
            await call()
        assert calls == 1

    async def test_retries_google_5xx(self, sleeps):
        calls = 0

        @retry(retry_on=embeddings.TRANSIENT_EMBEDDING_ERRORS, max_attempts=3)
        async def call():
            nonlocal calls
            calls += 1
            raise gexc.ServiceUnavailable("503")

        with pytest.raises(gexc.ServiceUnavailable):
            await call()
        assert calls == 3

    async def test_never_retries_circuit_open(self, sleeps):
        calls = 0

        @retry(retry_on=(Exception,), max_attempts=5)
        async def call():
            nonlocal calls
            calls += 1
            raise CircuitOpenError("groq")

        with pytest.raises(CircuitOpenError):
            await call()
        assert calls == 1

    async def test_never_retries_business_logic_errors(self, sleeps):
        calls = 0

        @retry(max_attempts=5)  # default retry_on: ConnectionError, TimeoutError
        async def call():
            nonlocal calls
            calls += 1
            raise ValueError("bad payload")

        with pytest.raises(ValueError):
            await call()
        assert calls == 1

    async def test_never_retry_parameter_wins(self, sleeps):
        class Fatal(ConnectionError):
            pass

        calls = 0

        @retry(retry_on=(ConnectionError,), never_retry=(Fatal,), max_attempts=5)
        async def call():
            nonlocal calls
            calls += 1
            raise Fatal("no")

        with pytest.raises(Fatal):
            await call()
        assert calls == 1

    async def test_delays_within_full_jitter_bounds(self, sleeps):
        base, cap, attempts = 0.2, 2.0, 7
        caps = [min(cap, base * 2 ** (n - 1)) for n in range(1, attempts)]
        assert caps == [0.2, 0.4, 0.8, 1.6, 2.0, 2.0]

        @retry(retry_on=(ConnectionError,), max_attempts=attempts,
               base_delay_s=base, max_delay_s=cap)
        async def always():
            raise ConnectionError("x")

        for _ in range(40):
            sleeps.clear()
            with pytest.raises(ConnectionError):
                await always()
            assert len(sleeps) == attempts - 1
            for delay, upper in zip(sleeps, caps):
                assert 0.0 <= delay <= upper

    async def test_jitter_is_uniform_over_zero_to_cap(self, sleeps, monkeypatch):
        bounds: list[tuple[float, float]] = []

        def _uniform(a, b):
            bounds.append((a, b))
            return b

        monkeypatch.setattr(retry_mod.random, "uniform", _uniform)

        @retry(retry_on=(ConnectionError,), max_attempts=4, base_delay_s=0.2, max_delay_s=0.5)
        async def always():
            raise ConnectionError("x")

        with pytest.raises(ConnectionError):
            await always()
        assert bounds == [(0, 0.2), (0, 0.4), (0, 0.5)]
        assert sleeps == [0.2, 0.4, 0.5]

    def test_works_on_sync_functions(self, sleeps):
        calls = 0

        @retry(retry_on=(ConnectionError,), max_attempts=3, base_delay_s=0.1, max_delay_s=1.0)
        def flaky(x):
            nonlocal calls
            calls += 1
            if calls < 3:
                raise ConnectionError("blip")
            return x * 2

        assert not inspect.iscoroutinefunction(flaky)
        assert flaky(21) == 42
        assert calls == 3
        assert len(sleeps) == 2
        assert 0 <= sleeps[0] <= 0.1 and 0 <= sleeps[1] <= 0.2

    def test_sync_never_retries_4xx(self, sleeps):
        calls = 0

        @retry(retry_on=(Exception,), max_attempts=3)
        def call():
            nonlocal calls
            calls += 1
            raise HTTPError(401)

        with pytest.raises(HTTPError):
            call()
        assert calls == 1

    async def test_async_wrapper_preserves_identity(self):
        @retry()
        async def documented():
            """doc"""
            return 1

        assert inspect.iscoroutinefunction(documented)
        assert documented.__name__ == "documented"
        assert documented.__doc__ == "doc"

    async def test_each_retry_logged_at_warning(self, sleeps, caplog):
        @retry(retry_on=(ConnectionError,), max_attempts=3, name="unit.flaky")
        async def always():
            raise ConnectionError("blip")

        with caplog.at_level(logging.WARNING, logger="app.resilience.retry"):
            with pytest.raises(ConnectionError):
                await always()
        records = [r for r in caplog.records if r.name == "app.resilience.retry"]
        assert len(records) == 2
        assert all(r.levelno == logging.WARNING for r in records)
        assert "unit.flaky attempt 1/3" in records[0].getMessage()


# ═══════════════════════════════════════════════════════════════════════════════
# Retry application points
# ═══════════════════════════════════════════════════════════════════════════════

class TestRetryApplication:

    async def test_pool_acquisition_retried_on_connection_error(self, sleeps):
        import psycopg  # noqa: PLC0415

        from app.db import connection as db_connection  # noqa: PLC0415

        conn = object()

        class FakePool:
            calls = 0

            async def getconn(self, timeout=None):
                FakePool.calls += 1
                if FakePool.calls < 3:
                    raise psycopg.OperationalError("connection reset")
                return conn

        assert await db_connection._acquire(FakePool()) is conn
        assert FakePool.calls == 3

    @pytest.mark.parametrize("exc_name", ["PoolTimeout", "PoolClosed", "TooManyRequests"])
    async def test_pool_level_errors_never_retried(self, sleeps, exc_name):
        """F4: PoolTimeout (already waited the full pool timeout) is never retried."""
        import psycopg_pool  # noqa: PLC0415

        from app.db import connection as db_connection  # noqa: PLC0415

        exc_type = getattr(psycopg_pool, exc_name)

        class FakePool:
            calls = 0

            async def getconn(self, timeout=None):
                FakePool.calls += 1
                raise exc_type("pool says no")

        with pytest.raises(exc_type):
            await db_connection._acquire(FakePool())
        assert FakePool.calls == 1
        assert sleeps == []

    async def test_ping_redis_is_a_single_attempt(self, sleeps, monkeypatch):
        """F5: health probe — no retry, fast False on an unreachable Redis."""
        monkeypatch.setattr(settings, "redis_url", "redis://localhost:1/15")
        cache._client = None
        started = time.monotonic()
        try:
            assert await cache.ping_redis() is False
        finally:
            await cache.close_redis()
        assert sleeps == []
        assert time.monotonic() - started < 2.5


# ═══════════════════════════════════════════════════════════════════════════════
# Circuit breaker — real Redis DB 15
# ═══════════════════════════════════════════════════════════════════════════════

class TestCircuitBreaker:

    async def test_providers_are_exactly_the_plan_names(self):
        assert PROVIDERS == ("groq", "gemini_llm", "gemini_embedding")
        with pytest.raises(ValueError):
            async with breaker("gemini_embed"):
                pass

    async def test_starts_closed(self, r15):
        assert await get_state("groq") == "CLOSED"
        assert await _circuit_keys(r15) == set()

    async def test_closed_to_open_at_threshold(self, r15):
        for i in range(1, settings.circuit_failure_threshold):
            await _fail_once("groq")
            assert await get_state("groq") == "CLOSED"
            assert await r15.get("circuit:groq:failure_count") == str(i)
        await _fail_once("groq")
        assert await get_state("groq") == "OPEN"
        assert settings.circuit_failure_threshold == 5

    async def test_open_fast_fails_without_calling(self, r15):
        await _force_open("groq")
        called = AsyncMock(return_value="x")
        started = time.monotonic()
        for _ in range(3):
            with pytest.raises(CircuitOpenError) as info:
                await call_with_breaker("groq", called)
            assert info.value.provider == "groq"
        assert time.monotonic() - started < 1.0
        called.assert_not_awaited()

    async def test_circuit_open_is_not_counted_and_state_stays_open(self, r15):
        await _force_open("groq")
        opened_at = await r15.get("circuit:groq:opened_at")
        with pytest.raises(CircuitOpenError):
            async with breaker("groq"):
                pass
        assert await r15.get("circuit:groq:opened_at") == opened_at
        assert await r15.exists("circuit:groq:failure_count") == 0

    async def test_success_resets_failure_count(self, r15):
        for _ in range(4):
            await _fail_once("groq")
        assert await r15.get("circuit:groq:failure_count") == "4"
        async with breaker("groq"):
            pass
        assert await r15.exists("circuit:groq:failure_count") == 0
        for _ in range(4):
            await _fail_once("groq")
        assert await get_state("groq") == "CLOSED"

    async def test_failure_count_expires_after_window(self, r15, monkeypatch):
        monkeypatch.setattr(settings, "circuit_window_s", 0.4)
        for _ in range(4):
            await _fail_once("groq")
        pttl = await r15.pttl("circuit:groq:failure_count")
        assert 0 < pttl <= 400
        await asyncio.sleep(0.6)
        assert await r15.exists("circuit:groq:failure_count") == 0
        for _ in range(4):  # 4 + 4 failures, but never 5 within one window
            await _fail_once("groq")
        assert await get_state("groq") == "CLOSED"
        assert await r15.get("circuit:groq:failure_count") == "4"

    async def test_open_to_half_open_after_cooldown(self, r15, fast_breaker):
        await _force_open("groq")
        with pytest.raises(CircuitOpenError):
            async with breaker("groq"):
                pass
        await asyncio.sleep(0.4)
        # Lazy transition: nothing has changed until the next call.
        assert await get_state("groq") == "OPEN"

        seen: dict[str, object] = {}
        async with breaker("groq"):
            seen["state"] = await get_state("groq")
            seen["probe_lock"] = await r15.exists("circuit:groq:probe_lock")
        assert seen == {"state": "HALF_OPEN", "probe_lock": 1}
        # Probe success → CLOSED with everything else cleared.
        assert await get_state("groq") == "CLOSED"
        assert await _circuit_keys(r15) == {"circuit:groq:state"}

    async def test_only_one_concurrent_probe(self, r15, fast_breaker):
        await _force_open("gemini_llm")
        await asyncio.sleep(0.4)
        executed = 0

        async def probe_call():
            nonlocal executed
            executed += 1
            await asyncio.sleep(0.2)
            return "ok"

        results = await asyncio.gather(
            *(call_with_breaker("gemini_llm", probe_call) for _ in range(10)),
            return_exceptions=True,
        )
        assert executed == 1
        assert results.count("ok") == 1
        assert sum(isinstance(r, CircuitOpenError) for r in results) == 9
        assert await get_state("gemini_llm") == "CLOSED"

    async def test_probe_failure_reopens(self, r15, fast_breaker):
        await _force_open("groq")
        first_opened = float(await r15.get("circuit:groq:opened_at"))
        await asyncio.sleep(0.4)
        await _fail_once("groq")  # this call is the probe
        assert await get_state("groq") == "OPEN"
        assert float(await r15.get("circuit:groq:opened_at")) > first_opened
        assert await r15.exists("circuit:groq:probe_lock") == 0
        with pytest.raises(CircuitOpenError):  # cooldown restarted
            async with breaker("groq"):
                pass

    async def test_probe_success_closes_after_reopen_cycle(self, r15, fast_breaker):
        await _force_open("groq")
        await asyncio.sleep(0.4)
        await _fail_once("groq")
        await asyncio.sleep(0.4)
        async with breaker("groq"):
            pass
        assert await get_state("groq") == "CLOSED"
        await _fail_once("groq")  # counter starts from zero again
        assert await r15.get("circuit:groq:failure_count") == "1"

    async def test_cancelled_probe_releases_the_lock(self, r15, fast_breaker):
        await _force_open("groq")
        await asyncio.sleep(0.4)
        started = asyncio.Event()

        async def hang():
            async with breaker("groq"):
                started.set()
                await asyncio.sleep(30)

        task = asyncio.create_task(hang())
        await started.wait()
        assert await r15.exists("circuit:groq:probe_lock") == 1
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        assert await r15.exists("circuit:groq:probe_lock") == 0
        assert await get_state("groq") == "HALF_OPEN"
        async with breaker("groq"):  # next caller becomes the probe
            pass
        assert await get_state("groq") == "CLOSED"

    async def test_key_names_and_ttls_are_exact(self, r15, fast_breaker):
        await _fail_once("groq")
        await _fail_once("groq")
        assert await _circuit_keys(r15) == {"circuit:groq:failure_count"}
        assert 0 < await r15.ttl("circuit:groq:failure_count") <= 60

        for _ in range(3):
            await _fail_once("groq")
        assert await _circuit_keys(r15) == {"circuit:groq:state", "circuit:groq:opened_at"}
        assert await r15.get("circuit:groq:state") == "OPEN"
        assert await r15.ttl("circuit:groq:state") == -1      # no TTL
        assert await r15.ttl("circuit:groq:opened_at") == -1

        await asyncio.sleep(0.4)
        async with breaker("groq"):
            assert await _circuit_keys(r15) == {
                "circuit:groq:state", "circuit:groq:opened_at", "circuit:groq:probe_lock",
            }
            assert 0 < await r15.pttl("circuit:groq:probe_lock") <= cb.PROBE_LOCK_TTL_MS
        assert await _circuit_keys(r15) == {"circuit:groq:state"}
        assert await r15.get("circuit:groq:state") == "CLOSED"
        assert await r15.ttl("circuit:groq:state") == -1

    async def test_providers_are_isolated(self, r15):
        await _force_open("groq")
        assert await get_state("gemini_llm") == "CLOSED"
        assert await get_state("gemini_embedding") == "CLOSED"
        assert await call_with_breaker("gemini_llm", AsyncMock(return_value=7)) == 7

    async def test_ignored_and_nested_circuit_open_errors_are_not_failures(self, r15):
        class NotAProviderFault(Exception):
            pass

        for _ in range(10):
            with pytest.raises(NotAProviderFault):
                async with breaker("groq", ignore=(NotAProviderFault,)):
                    raise NotAProviderFault()
            with pytest.raises(CircuitOpenError):
                async with breaker("groq"):
                    raise CircuitOpenError("gemini_llm")
        assert await get_state("groq") == "CLOSED"
        assert await r15.exists("circuit:groq:failure_count") == 0

    async def test_fail_open_when_redis_unreachable(self, monkeypatch, caplog):
        monkeypatch.setattr(settings, "redis_url", "redis://localhost:1/15")
        monkeypatch.setattr(cb, "_last_redis_warning", None)
        cache._client = None
        calls = 0

        async def provider_down():
            nonlocal calls
            calls += 1
            raise ConnectionError("provider down")

        started = time.monotonic()
        try:
            with caplog.at_level(logging.WARNING, logger="app.resilience.circuit_breaker"):
                for _ in range(10):  # far beyond the threshold — never opens
                    with pytest.raises(ConnectionError):
                        await call_with_breaker("groq", provider_down)
                assert await call_with_breaker("groq", AsyncMock(return_value="ok")) == "ok"
                assert await get_state("groq") == "CLOSED"
        finally:
            await cache.close_redis()
        assert calls == 10
        assert time.monotonic() - started < 10
        fail_open = [r for r in caplog.records
                     if r.name == "app.resilience.circuit_breaker" and "failing open" in r.getMessage()]
        assert len(fail_open) == 1  # rate-limited
        assert fail_open[0].levelno == logging.WARNING


# ═══════════════════════════════════════════════════════════════════════════════
# Wiring — LLM (groq / gemini_llm)
# ═══════════════════════════════════════════════════════════════════════════════

def _nested_item(col: str = "meta") -> DriftItem:
    return DriftItem(column_name=col, drift_type=DriftType.NEW_NESTED,
                     inferred_pg_type="JSONB", value_sample='{"a": 1}')


def _conflict_item(col: str = "amount") -> DriftItem:
    return DriftItem(column_name=col, drift_type=DriftType.TYPE_CONFLICT,
                     inferred_pg_type="TEXT", existing_pg_type="bigint", value_sample="abc")


def _ddl_state(table: str, item: DriftItem) -> dict:
    return {
        "payload": {item.column_name: {"a": 1}},
        "target_table": table,
        "source_id": "default",
        "job_id": "job-test",
        "db_reachable": True,
        "drift_report": DriftReport(target_table=table, drift_items=[item]),
        "semantic_context": None,
        "ddl_proposal": None,
        "validation_result": None,
        "insert_statement": None,
        "execution_error": None,
        "heal_attempts": 0,
        "last_heal_sql": None,
        "memory_written": False,
        "terminal_status": None,
        "terminal_reason": None,
    }


@pytest.fixture
def no_db_for_ddl_node(monkeypatch):
    """ddl_node without a database: schema and review lookups fail softly."""
    @asynccontextmanager
    async def _no_db():
        raise RuntimeError("no database in this unit test")
        yield  # pragma: no cover

    monkeypatch.setattr(ddl_node_mod, "get_connection", _no_db)


class TestLLMWiring:

    async def test_groq_open_goes_straight_to_gemini(self, r15, monkeypatch):
        await _force_open("groq")
        groq = AsyncMock(side_effect=AssertionError("Groq must not be called"))
        gemini = AsyncMock(return_value="```sql\nALTER TABLE t ADD COLUMN c JSONB\n```")
        monkeypatch.setattr(llm_agent, "_call_groq", groq)
        monkeypatch.setattr(llm_agent, "_call_gemini", gemini)

        assert await llm_agent._invoke_llm("prompt") == "ALTER TABLE t ADD COLUMN c JSONB"
        groq.assert_not_awaited()
        gemini.assert_awaited_once()
        assert await get_state("groq") == "OPEN"
        assert await get_state("gemini_llm") == "CLOSED"

    async def test_groq_failure_counts_once_on_groq_breaker(self, r15, monkeypatch):
        monkeypatch.setattr(llm_agent, "_call_groq", AsyncMock(side_effect=RuntimeError("401")))
        monkeypatch.setattr(llm_agent, "_call_gemini", AsyncMock(return_value="SELECT 1"))
        assert await llm_agent._invoke_llm("prompt") == "SELECT 1"
        assert await r15.get("circuit:groq:failure_count") == "1"
        assert await r15.exists("circuit:gemini_llm:failure_count") == 0

    async def test_both_open_raises_llm_circuit_open(self, r15, monkeypatch):
        await _force_open("groq")
        await _force_open("gemini_llm")
        groq = AsyncMock(side_effect=AssertionError("no Groq call"))
        gemini = AsyncMock(side_effect=AssertionError("no Gemini call"))
        monkeypatch.setattr(llm_agent, "_call_groq", groq)
        monkeypatch.setattr(llm_agent, "_call_gemini", gemini)

        with pytest.raises(llm_agent.LLMCircuitOpenError) as info:
            await llm_agent._invoke_llm("prompt")
        assert info.value.open_providers == ["groq", "gemini_llm"]
        assert isinstance(info.value, llm_agent.LLMUnavailableError)
        groq.assert_not_awaited()
        gemini.assert_not_awaited()

    async def test_groq_open_and_gemini_failing_is_circuit_open(self, r15, monkeypatch):
        await _force_open("groq")
        monkeypatch.setattr(llm_agent, "_call_gemini", AsyncMock(side_effect=RuntimeError("503")))
        with pytest.raises(llm_agent.LLMCircuitOpenError) as info:
            await llm_agent._invoke_llm("prompt")
        assert info.value.open_providers == ["groq"]

    async def test_both_failing_without_open_circuit_is_plain_unavailable(self, r15, monkeypatch):
        monkeypatch.setattr(llm_agent, "_call_groq", AsyncMock(side_effect=RuntimeError("g")))
        monkeypatch.setattr(llm_agent, "_call_gemini", AsyncMock(side_effect=RuntimeError("m")))
        with pytest.raises(llm_agent.LLMUnavailableError) as info:
            await llm_agent._invoke_llm("prompt")
        assert not isinstance(info.value, llm_agent.LLMCircuitOpenError)

    async def test_a_provider_that_never_answers_is_given_up(self, r15, monkeypatch):
        async def hangs(prompt):
            await asyncio.sleep(60)

        monkeypatch.setattr(settings, "llm_timeout_s", 0.05)
        monkeypatch.setattr(llm_agent, "_call_groq", hangs)
        monkeypatch.setattr(llm_agent, "_call_gemini", AsyncMock(return_value="SELECT 1"))
        assert await llm_agent._invoke_llm("prompt") == "SELECT 1"
        assert await r15.get("circuit:groq:failure_count") == "1"

        monkeypatch.setattr(llm_agent, "_call_gemini", hangs)
        with pytest.raises(llm_agent.LLMUnavailableError, match="no answer within 0.05 s"):
            await llm_agent._invoke_llm("prompt")
        assert await r15.get("circuit:gemini_llm:failure_count") == "1"

    async def test_both_providers_fit_into_the_sync_timeout(self):
        fields = type(settings).model_fields
        assert 2 * fields["llm_timeout_s"].default < fields["ingest_sync_timeout_s"].default

    async def test_the_gemini_sdk_does_not_retry_past_the_limit(self, monkeypatch):
        """Its default is 10 minutes, in a thread that nothing else can stop."""
        import google.generativeai as genai  # noqa: PLC0415

        calls = 0

        class Busy:
            def __init__(self, name):
                pass

            def generate_content(self, prompt, *, generation_config, request_options):
                def once():
                    nonlocal calls
                    calls += 1
                    raise gexc.ServiceUnavailable("503 high demand")

                assert request_options["timeout"] == settings.llm_timeout_s
                return request_options["retry"](once)()

        monkeypatch.setattr(settings, "gemini_api_key", "dummy-test-key")
        monkeypatch.setattr(settings, "llm_timeout_s", 1.5)
        monkeypatch.setattr(genai, "configure", lambda **kw: None)
        monkeypatch.setattr(genai, "GenerativeModel", Busy)
        started = time.monotonic()
        with pytest.raises(gexc.RetryError):
            await llm_agent._call_gemini("prompt")
        assert time.monotonic() - started < 3
        assert calls >= 2

    async def test_empty_response_is_a_provider_success(self, r15, monkeypatch):
        monkeypatch.setattr(llm_agent, "_call_groq", AsyncMock(return_value="```sql\n```"))
        with pytest.raises(llm_agent.LLMEmptyResponseError):
            await llm_agent._invoke_llm("prompt")
        assert await r15.exists("circuit:groq:failure_count") == 0

    async def test_self_heal_uses_the_same_breakers(self, r15, monkeypatch):
        await _force_open("groq")
        await _force_open("gemini_llm")
        groq = AsyncMock()
        gemini = AsyncMock()
        monkeypatch.setattr(llm_agent, "_call_groq", groq)
        monkeypatch.setattr(llm_agent, "_call_gemini", gemini)
        with pytest.raises(llm_agent.LLMCircuitOpenError):
            await llm_agent.generate_self_heal_sql(
                table_name="t", schema_columns=["id: bigint"], failed_sql="INSERT ...",
                pg_error_message="boom", pg_traceback="", rag_examples=[],
            )
        groq.assert_not_awaited()
        gemini.assert_not_awaited()

    @pytest.mark.parametrize("item_factory", [_nested_item, _conflict_item],
                             ids=["NEW_NESTED", "TYPE_CONFLICT"])
    async def test_ddl_node_both_open_dlq_llm_circuit_open(
        self, r15, monkeypatch, no_db_for_ddl_node, item_factory,
    ):
        await _force_open("groq")
        await _force_open("gemini_llm")
        groq = AsyncMock()
        gemini = AsyncMock()
        monkeypatch.setattr(llm_agent, "_call_groq", groq)
        monkeypatch.setattr(llm_agent, "_call_gemini", gemini)

        item = item_factory()
        result = await ddl_node_mod.ddl_node(_ddl_state("res_ddl_t", item))
        assert result["terminal_status"] == "DLQ"
        # No database in this unit test, so the DLQ row cannot be written (H1):
        # that is surfaced in terminal_reason instead of being lost silently.
        assert result["terminal_reason"].startswith("DLQ_WRITE_FAILED: LLM_CIRCUIT_OPEN")
        assert item.column_name in result["terminal_reason"]
        assert result["ddl_proposal"] is None
        groq.assert_not_awaited()
        gemini.assert_not_awaited()

    async def test_ddl_node_non_breaker_failure_keeps_old_reason(
        self, r15, monkeypatch, no_db_for_ddl_node,
    ):
        monkeypatch.setattr(llm_agent, "_call_groq", AsyncMock(side_effect=RuntimeError("g")))
        monkeypatch.setattr(llm_agent, "_call_gemini", AsyncMock(side_effect=RuntimeError("m")))
        result = await ddl_node_mod.ddl_node(_ddl_state("res_ddl_t", _nested_item()))
        assert result["terminal_status"] == "DLQ"
        # No database here: the DLQ write failure is surfaced (H1); the old reason is kept.
        assert result["terminal_reason"].startswith("DLQ_WRITE_FAILED: LLM unavailable for meta")

    def test_rule_engine_and_llm_agent_stay_separate(self):
        import ast  # noqa: PLC0415
        import pathlib  # noqa: PLC0415

        for src, forbidden in (("app/agent/llm_agent.py", "rule_engine"),
                               ("app/agent/rule_engine.py", "llm_agent")):
            tree = ast.parse(pathlib.Path(src).read_text())
            imported = {
                n.module for n in ast.walk(tree) if isinstance(n, ast.ImportFrom) and n.module
            } | {
                a.name for n in ast.walk(tree) if isinstance(n, ast.Import) for a in n.names
            }
            assert not any(forbidden in m for m in imported), (src, imported)


# ═══════════════════════════════════════════════════════════════════════════════
# Wiring — embeddings (gemini_embedding)
# ═══════════════════════════════════════════════════════════════════════════════

@pytest.fixture
def conn_into(monkeypatch):
    """Point a node module's get_connection at the rolled-back `db_conn`."""
    def _apply(module, conn):
        @asynccontextmanager
        async def _cm():
            yield conn

        monkeypatch.setattr(module, "get_connection", _cm)

    return _apply


class TestEmbeddingWiring:

    async def test_embed_open_raises_circuit_open_subclass(self, r15, monkeypatch):
        await _force_open("gemini_embedding")
        api = AsyncMock(side_effect=AssertionError("no API call when OPEN"))
        monkeypatch.setattr(embeddings, "_embed_gemini", api)
        with pytest.raises(embeddings.EmbeddingCircuitOpenError) as info:
            await embeddings.embed("text")
        assert isinstance(info.value, embeddings.EmbeddingUnavailableError)
        api.assert_not_awaited()

    async def test_transient_errors_retried_inside_breaker_count_once(
        self, r15, sleeps, monkeypatch,
    ):
        import google.generativeai as genai  # noqa: PLC0415

        monkeypatch.setattr(settings, "gemini_api_key", "dummy-test-key")
        monkeypatch.setattr(genai, "configure", lambda **kw: None)

        calls = 0

        def _embed_content(**kwargs):
            nonlocal calls
            calls += 1
            assert kwargs["request_options"] == {
                "timeout": settings.embedding_timeout_s, "retry": None}
            raise gexc.ServiceUnavailable("503 backend busy")

        monkeypatch.setattr(genai, "embed_content", _embed_content)
        with pytest.raises(embeddings.EmbeddingUnavailableError):
            await embeddings.embed("text")
        assert calls == settings.retry_max_attempts
        assert await r15.get("circuit:gemini_embedding:failure_count") == "1"

    async def test_auth_error_not_retried_but_counted(self, r15, sleeps, monkeypatch):
        import google.generativeai as genai  # noqa: PLC0415

        monkeypatch.setattr(settings, "gemini_api_key", "dummy-test-key")
        monkeypatch.setattr(genai, "configure", lambda **kw: None)

        calls = 0

        def _embed_content(**kwargs):
            nonlocal calls
            calls += 1
            raise gexc.InvalidArgument("API key not valid")

        monkeypatch.setattr(genai, "embed_content", _embed_content)
        for _ in range(settings.circuit_failure_threshold):
            with pytest.raises(embeddings.EmbeddingUnavailableError):
                await embeddings.embed("text")
        assert calls == settings.circuit_failure_threshold  # one call each, no retries
        assert await get_state("gemini_embedding") == "OPEN"
        with pytest.raises(embeddings.EmbeddingCircuitOpenError):
            await embeddings.embed("text")
        assert calls == settings.circuit_failure_threshold

    async def test_semantic_node_circuit_open_empty_rag(
        self, r15, db_conn, conn_into, monkeypatch,
    ):
        for ddl in _SYSTEM_TABLE_DDLS:  # inside the rolled-back transaction
            await db_conn.execute(ddl)
        await _force_open("gemini_embedding")
        api = AsyncMock(side_effect=AssertionError("no API call when OPEN"))
        monkeypatch.setattr(embeddings, "_embed_gemini", api)
        conn_into(semantic_node_mod, db_conn)

        state = _ddl_state("res_sem_t", _nested_item("meta"))
        state["drift_report"].drift_items.append(_conflict_item("amount"))
        result = await semantic_node_mod.semantic_node(state)

        ctx = result["semantic_context"]
        assert ctx.embedding_model_used == "circuit_open"
        assert ctx.rag_examples == []
        api.assert_not_awaited()

    async def test_semantic_node_other_unavailability_stays_unavailable(
        self, r15, db_conn, conn_into, monkeypatch,
    ):
        for ddl in _SYSTEM_TABLE_DDLS:
            await db_conn.execute(ddl)
        monkeypatch.setattr(embeddings, "_embed_gemini",
                            AsyncMock(side_effect=RuntimeError("quota project missing")))
        conn_into(semantic_node_mod, db_conn)

        result = await semantic_node_mod.semantic_node(_ddl_state("res_sem_t", _nested_item()))
        assert result["semantic_context"].embedding_model_used == "unavailable"
        assert result["semantic_context"].rag_examples == []

    async def test_memory_safe_embed_never_raises_when_open(self, r15, monkeypatch):
        await _force_open("gemini_embedding")
        api = AsyncMock()
        monkeypatch.setattr(embeddings, "_embed_gemini", api)
        assert await memory_node_mod._safe_embed("anything") == [0.0] * 768
        api.assert_not_awaited()

    async def test_memory_node_does_not_raise_when_embedding_open(
        self, r15, db_conn, conn_into, monkeypatch,
    ):
        for ddl in _SYSTEM_TABLE_DDLS:
            await db_conn.execute(ddl)
        await _force_open("gemini_embedding")
        monkeypatch.setattr(embeddings, "_embed_gemini", AsyncMock())
        conn_into(memory_node_mod, db_conn)

        state = _ddl_state("res_mem_t", DriftItem(
            column_name="note", drift_type=DriftType.NEW_SCALAR, inferred_pg_type="TEXT",
        ))
        state["terminal_status"] = "SUCCESS"
        result = await memory_node_mod.memory_node(state)
        assert result["memory_written"] is True


# ═══════════════════════════════════════════════════════════════════════════════
# F6 — empty API keys fail fast (no SDK client, no network)
# ═══════════════════════════════════════════════════════════════════════════════

@pytest.fixture
def no_sdk(monkeypatch):
    """Make every SDK entry point explode if touched; record any touch."""
    import google.generativeai as genai  # noqa: PLC0415
    import groq  # noqa: PLC0415

    from app.resilience import api_keys  # noqa: PLC0415

    touched: list[str] = []

    def _boom(name):
        def _f(*args, **kwargs):
            touched.append(name)
            raise AssertionError(f"SDK entry point {name} must not be used")
        return _f

    monkeypatch.setattr(groq, "Groq", _boom("groq.Groq"))
    monkeypatch.setattr(genai, "configure", _boom("genai.configure"))
    monkeypatch.setattr(genai, "GenerativeModel", _boom("genai.GenerativeModel"))
    monkeypatch.setattr(genai, "embed_content", _boom("genai.embed_content"))

    real_get_loop = asyncio.get_event_loop

    class _NoExecutorLoop:
        def __init__(self, loop):
            self._loop = loop

        def run_in_executor(self, *args, **kwargs):
            touched.append("run_in_executor")
            raise AssertionError("no executor (network) call expected")

        def __getattr__(self, item):
            return getattr(self._loop, item)

    monkeypatch.setattr(llm_agent.asyncio, "get_event_loop",
                        lambda: _NoExecutorLoop(real_get_loop()))
    api_keys.reset_warnings()
    yield touched
    api_keys.reset_warnings()


class TestEmptyApiKeys:

    @pytest.mark.parametrize("value", ["", "   "])
    async def test_groq_empty_key_fails_fast(self, r15, no_sdk, monkeypatch, value):
        monkeypatch.setattr(settings, "groq_api_key", value)
        with pytest.raises(llm_agent.LLMUnavailableError) as info:
            async with breaker("groq"):
                await llm_agent._call_groq("prompt")
        assert isinstance(info.value, llm_agent.LLMMissingKeyError)
        assert no_sdk == []
        assert await r15.get("circuit:groq:failure_count") == "1"

    @pytest.mark.parametrize("value", ["", "\t "])
    async def test_gemini_llm_empty_key_fails_fast(self, r15, no_sdk, monkeypatch, value):
        monkeypatch.setattr(settings, "gemini_api_key", value)
        with pytest.raises(llm_agent.LLMMissingKeyError):
            async with breaker("gemini_llm"):
                await llm_agent._call_gemini("prompt")
        assert no_sdk == []
        assert await r15.get("circuit:gemini_llm:failure_count") == "1"

    async def test_gemini_embedding_empty_key_fails_fast(self, r15, no_sdk, sleeps, monkeypatch):
        monkeypatch.setattr(settings, "gemini_api_key", "")
        with pytest.raises(embeddings.EmbeddingUnavailableError) as info:
            await embeddings.embed("text")
        assert isinstance(info.value, embeddings.EmbeddingMissingKeyError)
        assert no_sdk == []
        assert sleeps == []  # not retried
        assert await r15.get("circuit:gemini_embedding:failure_count") == "1"

    async def test_both_llm_keys_empty_invoke_raises_unavailable(self, r15, no_sdk, monkeypatch):
        monkeypatch.setattr(settings, "groq_api_key", "")
        monkeypatch.setattr(settings, "gemini_api_key", "")
        with pytest.raises(llm_agent.LLMUnavailableError) as info:
            await llm_agent._invoke_llm("prompt")
        assert not isinstance(info.value, llm_agent.LLMCircuitOpenError)
        assert no_sdk == []

    async def test_empty_key_trips_breaker_like_auth_error(self, r15, no_sdk, monkeypatch):
        monkeypatch.setattr(settings, "gemini_api_key", "")
        for _ in range(settings.circuit_failure_threshold):
            with pytest.raises(embeddings.EmbeddingMissingKeyError):
                await embeddings.embed("text")
        assert await get_state("gemini_embedding") == "OPEN"
        with pytest.raises(embeddings.EmbeddingCircuitOpenError):
            await embeddings.embed("text")
        assert no_sdk == []

    async def test_warning_once_per_provider_without_key_value(
        self, r15, no_sdk, monkeypatch, caplog,
    ):
        monkeypatch.setattr(settings, "groq_api_key", "")
        monkeypatch.setattr(settings, "gemini_api_key", " ")
        with caplog.at_level(logging.DEBUG):
            for _ in range(3):
                with pytest.raises(llm_agent.LLMUnavailableError):
                    await llm_agent._invoke_llm("prompt")
                with pytest.raises(embeddings.EmbeddingUnavailableError):
                    await embeddings.embed("text")
        key_warnings = [
            r for r in caplog.records
            if r.name == "app.resilience.api_keys" and r.levelno == logging.WARNING
        ]
        assert sorted(r.args[0] for r in key_warnings) == ["gemini_embedding", "gemini_llm", "groq"]
        assert all("is empty" in r.getMessage() for r in key_warnings)
        # No WARNING+ from the call sites for the missing key on every call.
        noisy = [r for r in caplog.records
                 if r.levelno >= logging.WARNING
                 and r.name in ("app.agent.llm_agent", "app.semantic.embeddings")]
        assert noisy == []

    async def test_key_value_never_logged(self, r15, monkeypatch, caplog):
        """A real-looking key that is set is never echoed anywhere in logs."""
        from app.resilience import api_keys  # noqa: PLC0415

        secret = "gsk_THIS_MUST_NEVER_APPEAR_IN_LOGS"
        assert api_keys.api_key_missing("groq", secret, "GROQ_API_KEY") is False
        with caplog.at_level(logging.DEBUG):
            api_keys.reset_warnings()
            api_keys.api_key_missing("groq", "", "GROQ_API_KEY")
        assert all(secret not in r.getMessage() for r in caplog.records)


# ═══════════════════════════════════════════════════════════════════════════════
# F3 — pooled connections are checked on checkout
# ═══════════════════════════════════════════════════════════════════════════════

class TestPoolConnectionCheck:

    async def test_terminated_backend_replaced_transparently(self, monkeypatch):
        import psycopg  # noqa: PLC0415
        from types import SimpleNamespace  # noqa: PLC0415

        from app.db import connection as db_connection  # noqa: PLC0415
        from tests.conftest import TEST_DSN  # noqa: PLC0415

        monkeypatch.setattr(
            db_connection, "settings",
            SimpleNamespace(postgres_dsn=TEST_DSN, effective_replica_dsn=TEST_DSN),
        )
        monkeypatch.setattr(db_connection, "primary_pool", None)
        monkeypatch.setattr(db_connection, "replica_pool", None)
        logging.getLogger("psycopg.pool").setLevel(logging.CRITICAL)
        await db_connection.init_pool()
        try:
            pool = db_connection.primary_pool
            assert pool._check is psycopg_pool_check()
            assert db_connection.replica_pool._check is psycopg_pool_check()

            # Check out every idle connection at once to learn all their PIDs.
            held = [await pool.getconn() for _ in range(pool.min_size)]
            pids = set()
            for c in held:
                cur = await c.execute("SELECT pg_backend_pid()")
                pids.add((await cur.fetchone())[0])
                await c.rollback()
            for c in held:
                await pool.putconn(c)

            # Kill them server-side from a separate connection.
            async with await psycopg.AsyncConnection.connect(
                TEST_DSN.replace("postgresql+psycopg://", "postgresql://"), autocommit=True,
            ) as admin:
                for pid in pids:
                    await admin.execute("SELECT pg_terminate_backend(%s)", (pid,))
            await asyncio.sleep(0.2)

            async with db_connection.get_connection() as conn:
                cur = await conn.execute("SELECT pg_backend_pid(), 1")
                new_pid, one = await cur.fetchone()
            assert one == 1
            assert new_pid not in pids
        finally:
            await db_connection.close_pool()


def psycopg_pool_check():
    import psycopg_pool  # noqa: PLC0415

    return psycopg_pool.AsyncConnectionPool.check_connection


@pytest.mark.parametrize("answer", [
    "ALTER TABLE t ADD COLUMN a JSONB",
    "```sql\nALTER TABLE t ADD COLUMN a JSONB\n```",
    "`ALTER TABLE t ADD COLUMN a JSONB`",
    "ALTER TABLE t ADD COLUMN a JSONB`\n",
    " ``ALTER TABLE t ADD COLUMN a JSONB`` ",
])
def test_llm_answer_is_stripped_of_backticks(answer):
    assert llm_agent._strip_fences(answer) == "ALTER TABLE t ADD COLUMN a JSONB"


def test_an_answer_of_backticks_only_is_empty():
    assert llm_agent._strip_fences("``` `` `") == ""

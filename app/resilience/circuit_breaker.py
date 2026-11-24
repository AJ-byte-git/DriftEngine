"""
app/resilience/circuit_breaker.py
─────────────────────────────────
Redis-backed circuit breaker, one per external provider
(docs/extended-features/plan.md § Layer 7 "Circuit Breaker — LLM Providers").

Providers (exactly these — master decision 23): ``groq``, ``gemini_llm``,
``gemini_embedding``.

State machine
-------------
::

    CLOSED     — calls pass.  Each failure INCRs failure_count (window TTL set on
                 the first failure).  A success resets the count.
                 failure_count >= circuit_failure_threshold (5) within
                 circuit_window_s (60s)                        → OPEN
    OPEN       — every call fails fast with CircuitOpenError (not attempted).
                 Once circuit_cooldown_s (30s) has passed since opened_at, the
                 next call moves the state to HALF_OPEN (lazily — no background
                 task) and tries to become the probe.
    HALF_OPEN  — exactly ONE call (the probe) passes: it must win an atomic
                 ``SET circuit:{p}:probe_lock NX PX``.  Every other caller gets
                 CircuitOpenError.
                 probe success → CLOSED (failure_count, opened_at, probe_lock cleared)
                 probe failure → OPEN again (opened_at = now)

Every transition runs inside one Lua script, so concurrent callers (in any
process) see a consistent state.  Time comes from Redis ``TIME`` — one clock
for every worker.

Redis keys (all under ``circuit:{provider}:``)
---------------------------------------------
=====================================  ==========================================  ===========================
Key                                    Value                                       TTL
=====================================  ==========================================  ===========================
``circuit:{provider}:state``           ``CLOSED`` / ``OPEN`` / ``HALF_OPEN``       none (managed).  Absent = CLOSED
``circuit:{provider}:failure_count``   consecutive failures in the current window  ``circuit_window_s`` (set on 1st failure)
``circuit:{provider}:opened_at``       Redis-clock epoch seconds of the last trip  none; deleted on CLOSE
``circuit:{provider}:probe_lock``      ``"1"`` while the HALF_OPEN probe runs      60 s safety expiry; deleted when the probe ends
=====================================  ==========================================  ===========================

Known limits of the probe lock (60 s safety expiry):
  - a probe call that runs longer than 60 s loses the lock, and one more caller
    can then probe;
  - if the acquire round-trip times out *after* Redis ran the script (lock
    taken, but the caller never learnt it was the probe), the circuit stays
    HALF_OPEN and rejects calls until the lock expires (≤ 60 s).

What counts as a failure
------------------------
Any ``Exception`` raised inside the protected block, except ``CircuitOpenError``
and the types passed in ``ignore=``: timeouts, connection errors, 5xx, 429,
exhausted internal retries, 4xx caused by the request, **and authentication
errors (401/403)**.  An invalid or missing API key is a persistent,
provider-level failure: counting it lets the breaker open and fail fast instead
of sending every request to a provider that will reject it.  Cancellation
(``asyncio.CancelledError``) is not a failure; a cancelled probe just releases
the probe lock.

Fail-open (plan.md CAP table)
-----------------------------
If Redis is unreachable or errors, the breaker behaves as CLOSED: the call goes
through, a WARNING is logged at most once per 30 s per process, and the
breaker never raises because of Redis.  Every Redis round-trip is bounded by a
short timeout so a hung Redis cannot stall the caller.

Public API
----------
``async with breaker("groq"): ...``
``await call_with_breaker("groq", coro_fn, *args, **kwargs)``
``await get_state("groq")``  → ``"CLOSED" | "OPEN" | "HALF_OPEN"`` (stored value)
``CircuitOpenError(provider)``
"""

from __future__ import annotations

import asyncio
import logging
import time
from contextlib import asynccontextmanager
from typing import Any, AsyncIterator, Awaitable, Callable, Literal, TypeVar

from app.cache import get_redis
from app.config import settings
from app.resilience.errors import CircuitOpenError

__all__ = [
    "PROVIDERS",
    "CircuitOpenError",
    "CircuitState",
    "breaker",
    "call_with_breaker",
    "get_state",
    "key",
]

logger = logging.getLogger(__name__)

T = TypeVar("T")

CircuitState = Literal["CLOSED", "OPEN", "HALF_OPEN"]

PROVIDERS: tuple[str, ...] = ("groq", "gemini_llm", "gemini_embedding")

# Safety expiry of the HALF_OPEN probe lock, in case the probing process dies.
PROBE_LOCK_TTL_MS = 60_000

# Upper bound on each breaker round-trip to Redis (fail-open on timeout).
_REDIS_OP_TIMEOUT_S = 1.0

# At most one "Redis unavailable" WARNING per this many seconds (per process).
_REDIS_WARN_INTERVAL_S = 30.0
_last_redis_warning: float | None = None


def key(provider: str, suffix: str) -> str:
    """``circuit:{provider}:{suffix}``."""
    return f"circuit:{provider}:{suffix}"


def _keys(provider: str) -> list[str]:
    return [
        key(provider, "state"),
        key(provider, "failure_count"),
        key(provider, "opened_at"),
        key(provider, "probe_lock"),
    ]


def _check_provider(provider: str) -> None:
    if provider not in PROVIDERS:
        raise ValueError(f"unknown circuit provider {provider!r}; expected one of {PROVIDERS}")


# ── Lua scripts (KEYS = state, failure_count, opened_at, probe_lock) ──────────

_LUA_NOW = """
local function now()
  local t = redis.call('TIME')
  return tonumber(t[1]) + tonumber(t[2]) / 1000000
end
local function trip()
  redis.call('SET', KEYS[1], 'OPEN')
  redis.call('SET', KEYS[3], string.format('%.6f', now()))
  redis.call('DEL', KEYS[2], KEYS[4])
  return 'OPEN'
end
"""

# ARGV: cooldown_s, probe_lock_ttl_ms
# Returns: CLOSED (pass) | PROBE (pass as the probe) | OPEN / HALF_OPEN (reject)
_ACQUIRE_LUA = _LUA_NOW + """
local state = redis.call('GET', KEYS[1])
if state ~= 'OPEN' and state ~= 'HALF_OPEN' then return 'CLOSED' end
if state == 'OPEN' then
  local opened = tonumber(redis.call('GET', KEYS[3]) or '0') or 0
  if now() - opened < tonumber(ARGV[1]) then return 'OPEN' end
  redis.call('SET', KEYS[1], 'HALF_OPEN')
end
if redis.call('SET', KEYS[4], '1', 'NX', 'PX', ARGV[2]) then return 'PROBE' end
return 'HALF_OPEN'
"""

# ARGV: threshold, window_ms, is_probe ('1'/'0')
_FAILURE_LUA = _LUA_NOW + """
local state = redis.call('GET', KEYS[1])
if ARGV[3] == '1' and state == 'HALF_OPEN' then return trip() end
if state == 'OPEN' or state == 'HALF_OPEN' then return state end
local n = redis.call('INCR', KEYS[2])
if n == 1 then redis.call('PEXPIRE', KEYS[2], ARGV[2]) end
if n >= tonumber(ARGV[1]) then return trip() end
return 'CLOSED'
"""

# ARGV: is_probe ('1'/'0')
_SUCCESS_LUA = """
local state = redis.call('GET', KEYS[1])
if ARGV[1] == '1' and state == 'HALF_OPEN' then
  redis.call('SET', KEYS[1], 'CLOSED')
  redis.call('DEL', KEYS[2], KEYS[3], KEYS[4])
  return 'CLOSED'
end
if state == 'OPEN' or state == 'HALF_OPEN' then return state end
redis.call('SET', KEYS[1], 'CLOSED')
redis.call('DEL', KEYS[2])
return 'CLOSED'
"""


# ── Redis access (fail-open) ──────────────────────────────────────────────────

def _warn_redis(op: str, exc: BaseException) -> None:
    """Log a rate-limited WARNING that Redis is unavailable (breaker fails open)."""
    global _last_redis_warning
    now = time.monotonic()
    if _last_redis_warning is None or now - _last_redis_warning >= _REDIS_WARN_INTERVAL_S:
        _last_redis_warning = now
        logger.warning(
            "circuit_breaker: Redis unavailable during %s (%s: %s) — failing open "
            "(breaker treated as CLOSED)", op, type(exc).__name__, exc,
        )
    else:
        logger.debug("circuit_breaker: Redis unavailable during %s (%s)", op, exc)


async def _run_script(op: str, provider: str, lua: str, args: list[Any]) -> str | None:
    """Run a breaker script; return its result, or None if Redis failed."""
    try:
        client = get_redis()
        script = client.register_script(lua)
        result = await asyncio.wait_for(
            script(keys=_keys(provider), args=args), timeout=_REDIS_OP_TIMEOUT_S
        )
        return result if isinstance(result, str) else (
            result.decode() if isinstance(result, bytes) else str(result)
        )
    except asyncio.CancelledError:
        raise
    except Exception as exc:  # noqa: BLE001 — fail-open: never raise because of Redis
        _warn_redis(f"{op}({provider})", exc)
        return None


async def _acquire(provider: str) -> bool:
    """Admit or reject a call.  Returns True if the call is the HALF_OPEN probe.

    Raises CircuitOpenError when the call must not be attempted.
    """
    result = await _run_script(
        "acquire", provider, _ACQUIRE_LUA,
        [settings.circuit_cooldown_s, PROBE_LOCK_TTL_MS],
    )
    if result in ("OPEN", "HALF_OPEN"):
        logger.info("circuit_breaker: %s is %s — failing fast", provider, result)
        raise CircuitOpenError(provider)
    if result == "PROBE":
        logger.warning("circuit_breaker: %s HALF_OPEN — letting one probe call through", provider)
        return True
    return False  # CLOSED, or Redis unavailable (fail-open)


async def _record_failure(provider: str, is_probe: bool, exc: BaseException) -> None:
    result = await _run_script(
        "record_failure", provider, _FAILURE_LUA,
        [
            settings.circuit_failure_threshold,
            int(float(settings.circuit_window_s) * 1000),
            "1" if is_probe else "0",
        ],
    )
    if result == "OPEN":
        logger.warning(
            "circuit_breaker: %s OPEN after %s (%s: %s)",
            provider, "probe failure" if is_probe else "failure threshold",
            type(exc).__name__, exc,
        )


async def _record_success(provider: str, is_probe: bool) -> None:
    result = await _run_script(
        "record_success", provider, _SUCCESS_LUA, ["1" if is_probe else "0"]
    )
    if is_probe and result == "CLOSED":
        logger.warning("circuit_breaker: %s probe succeeded — CLOSED", provider)


async def _release_probe(provider: str) -> None:
    """Drop the probe lock without changing state (probe cancelled / ignored error)."""
    try:
        await asyncio.wait_for(
            get_redis().delete(key(provider, "probe_lock")), timeout=_REDIS_OP_TIMEOUT_S
        )
    except asyncio.CancelledError:
        raise
    except Exception as exc:  # noqa: BLE001
        _warn_redis(f"release_probe({provider})", exc)


# ── Public API ────────────────────────────────────────────────────────────────

@asynccontextmanager
async def breaker(
    provider: str,
    *,
    ignore: tuple[type[BaseException], ...] = (),
) -> AsyncIterator[None]:
    """Protect the enclosed call with *provider*'s circuit breaker.

    Raises CircuitOpenError (before running the block) when the circuit is OPEN,
    or HALF_OPEN with the probe already taken.  Exceptions from the block are
    recorded as failures (unless in *ignore*) and re-raised unchanged.
    """
    _check_provider(provider)
    is_probe = await _acquire(provider)
    try:
        yield
    except CircuitOpenError:
        # A nested breaker refused the call — not a failure of this provider.
        if is_probe:
            await _release_probe(provider)
        raise
    except Exception as exc:
        if ignore and isinstance(exc, ignore):
            if is_probe:
                await _release_probe(provider)
        else:
            await _record_failure(provider, is_probe, exc)
        raise
    except BaseException:
        # Cancellation / interpreter exit: not a provider failure.
        if is_probe:
            try:
                await asyncio.shield(_release_probe(provider))
            except BaseException:  # noqa: BLE001 — best effort while cancelling
                pass
        raise
    else:
        await _record_success(provider, is_probe)


async def call_with_breaker(
    provider: str,
    coro_fn: Callable[..., Awaitable[T]],
    *args: Any,
    **kwargs: Any,
) -> T:
    """``await coro_fn(*args, **kwargs)`` inside ``breaker(provider)``."""
    async with breaker(provider):
        return await coro_fn(*args, **kwargs)


async def get_state(provider: str) -> CircuitState:
    """Return the stored state of *provider*'s breaker.

    Absent key → ``"CLOSED"``.  The OPEN → HALF_OPEN transition is lazy, so an
    OPEN circuit whose cooldown has passed still reads ``"OPEN"`` until the next
    call.  If Redis is unavailable this returns ``"CLOSED"`` — the state the
    breaker behaves as when failing open.  Never raises because of Redis.
    """
    _check_provider(provider)
    try:
        value = await asyncio.wait_for(
            get_redis().get(key(provider, "state")), timeout=_REDIS_OP_TIMEOUT_S
        )
    except asyncio.CancelledError:
        raise
    except Exception as exc:  # noqa: BLE001
        _warn_redis(f"get_state({provider})", exc)
        return "CLOSED"
    if isinstance(value, bytes):
        value = value.decode()
    if value in ("OPEN", "HALF_OPEN"):
        return value  # type: ignore[return-value]
    return "CLOSED"

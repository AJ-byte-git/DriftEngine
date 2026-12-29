"""
app/resilience/retry.py
───────────────────────
``retry(...)`` — decorator for transient-error retries with exponential backoff
and **full jitter** (docs/extended-features/plan.md § Layer 7 "Retry with
Exponential Backoff").

Works on both ``async def`` and plain functions::

    @retry(retry_on=(PoolTimeout, TooManyRequests))
    async def _acquire(pool): ...

Delay before retry *n* (n = 1 for the first retry)::

    cap   = min(max_delay_s, base_delay_s * 2 ** (n - 1))
    delay = random.uniform(0, cap)          # full jitter

Defaults come from settings at *call* time (``retry_max_attempts``,
``retry_base_delay_s``, ``retry_max_delay_s``) so they can be tuned or
monkeypatched without re-decorating; every value can be overridden per use.
``max_attempts`` counts the first call (3 = 1 call + 2 retries).

What is retried — only exceptions in ``retry_on`` (a whitelist), **except**:
  - ``CircuitOpenError`` (the breaker already decided not to call),
  - any exception carrying a 4xx HTTP status (``status_code`` / ``code`` /
    ``status`` / ``response.status_code``) — auth errors, bad requests and
    429 alike,
  - anything in ``never_retry``.
Business-logic errors are never retried because they are not in ``retry_on``.

Usage rule (plan.md § Layer 7): apply only to *acquiring* something or to
idempotent reads/calls.  Never to DDL, INSERT, DLQ or memory writes, nor to
LLM DDL generation (the circuit breaker covers that).

Each retry is logged at WARNING.
"""

from __future__ import annotations

import asyncio
import functools
import inspect
import logging
import random
import time
from typing import Any, Callable, TypeVar

from app.config import settings
from app.resilience.errors import CircuitOpenError

logger = logging.getLogger(__name__)

F = TypeVar("F", bound=Callable[..., Any])

DEFAULT_RETRY_ON: tuple[type[BaseException], ...] = (ConnectionError, TimeoutError)


def _http_status(exc: BaseException) -> int | None:
    """Best-effort HTTP status of an SDK exception, or None."""
    for attr in ("status_code", "code", "status"):
        value = getattr(exc, attr, None)
        if isinstance(value, int) and not isinstance(value, bool):
            return value
    response = getattr(exc, "response", None)
    value = getattr(response, "status_code", None)
    if isinstance(value, int) and not isinstance(value, bool):
        return value
    return None


def is_client_error(exc: BaseException) -> bool:
    """True if *exc* carries a 4xx HTTP status (auth, bad request, 429, ...)."""
    status = _http_status(exc)
    return status is not None and 400 <= status < 500


def _should_retry(
    exc: BaseException,
    retry_on: tuple[type[BaseException], ...],
    never_retry: tuple[type[BaseException], ...],
) -> bool:
    if isinstance(exc, CircuitOpenError):
        return False
    if never_retry and isinstance(exc, never_retry):
        return False
    if is_client_error(exc):
        return False
    return isinstance(exc, retry_on)


def backoff_delay(retry_number: int, base_delay_s: float, max_delay_s: float) -> float:
    """Full-jitter delay before retry *retry_number* (1-based)."""
    cap = min(max_delay_s, base_delay_s * (2 ** (retry_number - 1)))
    return random.uniform(0, cap)


def retry(
    *,
    retry_on: tuple[type[BaseException], ...] = DEFAULT_RETRY_ON,
    never_retry: tuple[type[BaseException], ...] = (),
    max_attempts: int | None = None,
    base_delay_s: float | None = None,
    max_delay_s: float | None = None,
    name: str | None = None,
) -> Callable[[F], F]:
    """Decorate a sync or async function with retry + full-jitter backoff."""

    def _params() -> tuple[int, float, float]:
        attempts = max_attempts if max_attempts is not None else settings.retry_max_attempts
        base = base_delay_s if base_delay_s is not None else settings.retry_base_delay_s
        cap = max_delay_s if max_delay_s is not None else settings.retry_max_delay_s
        return max(1, int(attempts)), float(base), float(cap)

    def decorator(fn: F) -> F:
        label = name or getattr(fn, "__qualname__", repr(fn))

        def _log(attempt: int, attempts: int, exc: BaseException, delay: float) -> None:
            logger.warning(
                "retry: %s attempt %d/%d failed (%s: %s) — retrying in %.3fs",
                label, attempt, attempts, type(exc).__name__, exc, delay,
            )

        if inspect.iscoroutinefunction(fn):
            @functools.wraps(fn)
            async def async_wrapper(*args: Any, **kwargs: Any) -> Any:
                attempts, base, cap = _params()
                for attempt in range(1, attempts + 1):
                    try:
                        return await fn(*args, **kwargs)
                    except Exception as exc:
                        if attempt >= attempts or not _should_retry(exc, retry_on, never_retry):
                            raise
                        delay = backoff_delay(attempt, base, cap)
                        _log(attempt, attempts, exc, delay)
                        await asyncio.sleep(delay)
                raise AssertionError("unreachable")  # pragma: no cover

            return async_wrapper  # type: ignore[return-value]

        @functools.wraps(fn)
        def sync_wrapper(*args: Any, **kwargs: Any) -> Any:
            attempts, base, cap = _params()
            for attempt in range(1, attempts + 1):
                try:
                    return fn(*args, **kwargs)
                except Exception as exc:
                    if attempt >= attempts or not _should_retry(exc, retry_on, never_retry):
                        raise
                    delay = backoff_delay(attempt, base, cap)
                    _log(attempt, attempts, exc, delay)
                    time.sleep(delay)
            raise AssertionError("unreachable")  # pragma: no cover

        return sync_wrapper  # type: ignore[return-value]

    return decorator

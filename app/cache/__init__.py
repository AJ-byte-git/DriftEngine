"""
app/cache/__init__.py
─────────────────────
Redis client helper (redis.asyncio).

Redis holds ephemeral, high-frequency state (idempotency keys, rate limits, job
streams, schema cache, circuit-breaker state).  It is deliberately **not** on the
critical write path (see the CAP table in docs/extended-features/plan.md), so
nothing here may stop the application from starting or serving when Redis is down:

- ``get_redis()``   lazily creates one module-level client (no I/O at creation).
- ``ping_redis()``  returns True/False and never raises.
- ``close_redis()`` closes and discards the client; safe to call repeatedly.

Retry (plan.md § Layer 7): idempotent helpers retry transient Redis errors
(connection / timeout) with exponential backoff + full jitter via
``app.resilience.retry``.  Today that is the PING behind ``ping_redis()``.
Non-idempotent commands (INCR, XADD, ...) must not be wrapped.

Host port for the driftengine Redis container is 6380 — never 6379 (foreign).
"""

import asyncio
import logging

import redis.asyncio as aioredis
from redis.exceptions import ConnectionError as RedisConnectionError
from redis.exceptions import TimeoutError as RedisTimeoutError

from app.config import settings
from app.resilience.retry import retry

logger = logging.getLogger(__name__)

# Module-level client; created lazily by get_redis().
_client: aioredis.Redis | None = None

# Keep the startup ping fast when Redis is down.
_PING_TIMEOUT_SECONDS = 2.0


def get_redis() -> aioredis.Redis:
    """Return the shared Redis client, creating it on first use.

    ``Redis.from_url`` does not open a connection, so this never fails because
    Redis is unreachable.
    """
    global _client
    if _client is None:
        _client = aioredis.Redis.from_url(settings.redis_url, decode_responses=True)
    return _client


# Transient Redis errors worth retrying for idempotent commands.
TRANSIENT_REDIS_ERRORS: tuple[type[BaseException], ...] = (
    RedisConnectionError,
    RedisTimeoutError,
    ConnectionError,
    TimeoutError,  # asyncio.wait_for timeout
)


@retry(retry_on=TRANSIENT_REDIS_ERRORS, name="redis.ping")
async def _ping() -> bool:
    return bool(await asyncio.wait_for(get_redis().ping(), timeout=_PING_TIMEOUT_SECONDS))


async def ping_redis() -> bool:
    """Return True if Redis answers PING, False otherwise.  Never raises.

    Transient connection/timeout errors are retried (idempotent read).
    """
    try:
        return await _ping()
    except Exception as exc:  # noqa: BLE001 — contract: never raise
        logger.debug("ping_redis: Redis unreachable (%s)", exc)
        return False


async def close_redis() -> None:
    """Close the shared client (if any).  Never raises."""
    global _client
    client, _client = _client, None
    if client is None:
        return
    try:
        await client.aclose()
    except Exception as exc:  # noqa: BLE001
        logger.debug("close_redis: error while closing (%s)", exc)

"""
app/gateway/rate_limiter.py
───────────────────────────
Per-source request rate limiter (plan.md § Layer 2 — Rate Limiting).

Algorithm: two **fixed windows** per ``source_id``, checked atomically
------------------------------------------------------------------
=====================================================  ==========================  ==========================
Key                                                    Limit                       Expires (``EXPIREAT``)
=====================================================  ==========================  ==========================
``ratelimit:{source_id}:m:{epoch_minute}``             ``rate_limit_per_minute``   end of that minute
``ratelimit:{source_id}:b:{epoch_10s_bucket}``         ``rate_limit_burst``        end of that 10 s bucket
=====================================================  ==========================  ==========================

(``epoch_minute = floor(now / 60)``, ``epoch_10s_bucket = floor(now / burst_window_s)``;
the burst window is ``rate_limit_burst_window_s``, default 10.)

One Lua script reads both counters; only if *both* are under their limit does it
``INCR`` both (and ``EXPIREAT`` them at the window boundary).  A rejected
request therefore does **not** consume budget, and a request is never counted
in one window but refused by the other.  When a window is full the script
returns the seconds until that window ends (the larger one if both are full),
rounded up, at least 1 — sent as ``Retry-After``.

The clock is Redis ``TIME`` (one clock for every API process / worker), not the
host clock.

Why fixed windows and not a token bucket
----------------------------------------
The original plan text said "token bucket" but its own flow was
``INCR`` + ``EXPIREAT`` on a window key, which *is* a fixed-window counter.  That
is what is implemented: it needs one ``INCR`` per window, no read-modify-write of
a (tokens, timestamp) pair, and its keys expire on their own.  Cost: a client can
send up to 2× the limit around a window boundary (e.g. 20 requests at 0:09 and 20
at 0:10).  For an ingestion gateway whose real protection is the queue depth
guard (``backpressure.py``), that edge is acceptable.  The 10 s burst window
bounds how bad such a spike can be.

Fail-open
---------
If Redis is unreachable (or the call takes more than 1 s) the request is
allowed and a rate-limited WARNING is logged (plan.md CAP table).
"""

from __future__ import annotations

import asyncio
import logging

from fastapi import HTTPException, status

from app.cache import get_redis
from app.config import settings
from app.gateway import REDIS_OP_TIMEOUT_S, warn_redis_unavailable

logger = logging.getLogger(__name__)

_MINUTE_WINDOW_S = 60

# KEYS[1] = "ratelimit:{source_id}:"  (prefix; the window keys are built from Redis TIME)
# ARGV    = minute_limit, burst_limit, burst_window_s
# Returns {allowed (1/0), retry_after_s, window ("m" | "b" | "mb" | "")}
_LUA = """
local t = redis.call('TIME')
local now = tonumber(t[1]) + tonumber(t[2]) / 1000000
local sec = tonumber(t[1])
local mlimit = tonumber(ARGV[1])
local blimit = tonumber(ARGV[2])
local bwin = tonumber(ARGV[3])

local m_idx = math.floor(sec / 60)
local b_idx = math.floor(sec / bwin)
local m_key = KEYS[1] .. 'm:' .. m_idx
local b_key = KEYS[1] .. 'b:' .. b_idx
local m_end = (m_idx + 1) * 60
local b_end = (b_idx + 1) * bwin

local m_count = tonumber(redis.call('GET', m_key) or '0')
local b_count = tonumber(redis.call('GET', b_key) or '0')

local retry = 0
local which = ''
if m_count >= mlimit then
  retry = math.max(retry, math.ceil(m_end - now))
  which = which .. 'm'
end
if b_count >= blimit then
  retry = math.max(retry, math.ceil(b_end - now))
  which = which .. 'b'
end
if which ~= '' then
  if retry < 1 then retry = 1 end
  return {0, retry, which}
end

redis.call('INCR', m_key)
redis.call('EXPIREAT', m_key, m_end)
redis.call('INCR', b_key)
redis.call('EXPIREAT', b_key, b_end)
return {1, 0, ''}
"""


def window_prefix(source_id: str) -> str:
    """``ratelimit:{source_id}:`` — the window keys are ``<prefix>m:<n>`` / ``<prefix>b:<n>``."""
    return f"ratelimit:{source_id}:"


async def check_rate_limit(source_id: str) -> None:
    """Count this request for *source_id*; raise HTTP 429 when a window is full.

    The 429 carries ``Retry-After`` (whole seconds until the full window ends,
    at least 1).  Returns normally when allowed — and when Redis is unavailable
    (fail-open).
    """
    try:
        script = get_redis().register_script(_LUA)
        allowed, retry_after, which = await asyncio.wait_for(
            script(
                keys=[window_prefix(source_id)],
                args=[
                    settings.rate_limit_per_minute,
                    settings.rate_limit_burst,
                    settings.rate_limit_burst_window_s,
                ],
            ),
            timeout=REDIS_OP_TIMEOUT_S,
        )
    except asyncio.CancelledError:
        raise
    except Exception as exc:  # noqa: BLE001 — fail-open: never reject because Redis is down
        warn_redis_unavailable("rate_limiter", "check", exc)
        return

    if int(allowed) == 1:
        return

    retry_after = max(1, int(retry_after))
    which = which.decode() if isinstance(which, bytes) else which
    scope = {
        "m": f"{settings.rate_limit_per_minute} requests per minute",
        "b": f"{settings.rate_limit_burst} requests per {settings.rate_limit_burst_window_s} seconds",
    }
    limits = " and ".join(scope[w] for w in which)
    logger.info("rate limit hit: source_id=%s window=%s retry_after=%ss", source_id, which, retry_after)
    raise HTTPException(
        status_code=status.HTTP_429_TOO_MANY_REQUESTS,
        detail=f"Rate limit exceeded for source '{source_id}' ({limits}). Retry in {retry_after}s.",
        headers={"Retry-After": str(retry_after)},
    )

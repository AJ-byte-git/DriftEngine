"""
app/cache/schema_cache.py
─────────────────────────
Cache-aside schema snapshots in Redis (docs/extended-features/plan.md § Layer 6).

Key ``schema_cache:{table_name}``, value JSON ``{column_name: data_type}``,
TTL ``SCHEMA_CACHE_TTL_S`` (30 s).

Who uses it:

- ``inspector_node`` writes, only after its transaction has committed.
- ``semantic_graph`` (the semantic layer) reads, and fills the entry on a miss.
  It is the **only** reader.  INSERT construction, validation, DDL generation,
  healing and the inspector always read ``information_schema`` live.
- ``inspector_node`` and ``execution_node`` invalidate after committed DDL.

Contract:

- **Fail-open.**  No function here raises for a Redis problem or a bad value;
  a failed read is a miss, a failed write or delete is logged and dropped.  Each
  round trip is bounded by ``REDIS_OP_TIMEOUT_S``.
- A missing table is never cached: an empty column map is not stored.
- No in-process cache: graph nodes run across several workers and read other
  tables' schemas, so Redis is the only shared, invalidatable copy.

A reader that queried the database before a DDL commit can store the old columns
just after the invalidation.  That entry lasts at most one TTL from the moment it
was written, and can only affect the semantic layer's hints.
"""

from __future__ import annotations

import asyncio
import json
import logging

from app.cache import get_redis
from app.config import settings
from app.gateway import REDIS_OP_TIMEOUT_S, warn_redis_unavailable
from app.observability import metrics, tracing

logger = logging.getLogger(__name__)

_COMPONENT = "schema_cache"

# PostgreSQL truncates identifiers to this many characters.
_PG_IDENTIFIER_MAX = 63


def schema_key(table_name: str) -> str:
    """``schema_cache:{table_name}``."""
    return f"schema_cache:{table_name}"


async def get_schema(table_name: str) -> dict[str, str] | None:
    """``_lookup``, counted as a cache hit or miss."""
    columns = await _lookup(table_name)
    metrics.record_cache("schema", columns is not None)
    tracing.add_event("schema_cache.lookup", {"cache.hit": columns is not None})
    return columns


async def _lookup(table_name: str) -> dict[str, str] | None:
    """Return the cached ``{column_name: data_type}``, or None on a miss.

    None also when Redis is unavailable or the entry is not a non-empty
    string-to-string JSON object.
    """
    try:
        raw = await asyncio.wait_for(
            get_redis().get(schema_key(table_name)), timeout=REDIS_OP_TIMEOUT_S
        )
        if raw is None:
            logger.debug("schema_cache: miss for %s", table_name)
            return None
        columns = json.loads(raw)
    except asyncio.CancelledError:
        raise
    except Exception as exc:  # noqa: BLE001 — fail-open (Redis error or unreadable value)
        warn_redis_unavailable(_COMPONENT, "get", exc)
        return None

    if (
        not isinstance(columns, dict)
        or not columns
        or not all(isinstance(v, str) for v in columns.values())
    ):
        logger.warning("schema_cache: unreadable entry for %s — ignoring", table_name)
        return None
    logger.debug("schema_cache: hit for %s", table_name)
    return columns


async def set_schema(table_name: str, columns: dict[str, str]) -> None:
    """Store *columns* for *table_name*.  Call only with committed schema.

    An empty map (the table does not exist) is not stored.  Never raises.
    """
    if not columns:
        return
    try:
        await asyncio.wait_for(
            get_redis().set(
                schema_key(table_name),
                json.dumps(columns),
                ex=settings.schema_cache_ttl_s,
            ),
            timeout=REDIS_OP_TIMEOUT_S,
        )
    except asyncio.CancelledError:
        raise
    except Exception as exc:  # noqa: BLE001 — fail-open
        warn_redis_unavailable(_COMPONENT, "set", exc)


async def invalidate_schema(*table_names: str) -> None:
    """Delete the entries for *table_names*.  Call after DDL has committed.

    Also deletes the spelling PostgreSQL stores for an unquoted identifier
    (lower-case, truncated), so DDL written against ``Orders`` drops the entry
    for ``orders``.  Never raises.
    """
    keys = {
        schema_key(spelling)
        for name in table_names
        for spelling in (name, name.lower()[:_PG_IDENTIFIER_MAX])
    }
    if not keys:
        return
    try:
        await asyncio.wait_for(get_redis().delete(*keys), timeout=REDIS_OP_TIMEOUT_S)
    except asyncio.CancelledError:
        raise
    except Exception as exc:  # noqa: BLE001 — fail-open; the entry expires on its own
        warn_redis_unavailable(_COMPONENT, "delete", exc)

"""
app/resilience/api_keys.py
──────────────────────────
Fail-fast check for empty provider API keys (master decision 25).

``api_key_missing(provider, value, env_name)`` returns True when *value* is
empty or whitespace.  Callers then raise their provider's existing
"unavailable" error **before** constructing any SDK client or touching the
network.  The raise happens inside the provider's circuit breaker, so it counts
as a breaker failure, like an auth error.

A WARNING is logged once per provider per process.  It names the environment
variable, never the key's value.
"""

from __future__ import annotations

import logging

logger = logging.getLogger(__name__)

_warned: set[str] = set()


def api_key_missing(provider: str, value: str | None, env_name: str) -> bool:
    """True if the key is empty/whitespace (warn once per provider)."""
    if value is not None and value.strip():
        return False
    if provider not in _warned:
        _warned.add(provider)
        logger.warning(
            "%s: %s is empty — failing fast without calling the provider "
            "(counted as a circuit-breaker failure; logged once per process)",
            provider, env_name,
        )
    return True


def reset_warnings() -> None:
    """Forget which providers were warned about (tests only)."""
    _warned.clear()

"""
app/resilience/errors.py
────────────────────────
Error types shared by the resilience modules.

Kept in a leaf module (no app imports) so ``retry.py`` can recognise
``CircuitOpenError`` without importing ``circuit_breaker.py`` — which imports
``app.cache``, which itself uses ``retry`` — and so avoid an import cycle.
"""

from __future__ import annotations


class CircuitOpenError(Exception):
    """Raised when a provider's circuit breaker is OPEN (or HALF_OPEN with the
    single probe already in flight).  The call was *not* attempted.

    Never retried by ``app.resilience.retry`` and never counted as a breaker
    failure.
    """

    def __init__(self, provider: str, pg_error_message: str | None = None,
                 pg_traceback: str | None = None):
        message = f"circuit breaker OPEN for provider '{provider}'"
        super().__init__(message)
        self.provider = provider
        self.message = message
        self.pg_error_message = pg_error_message
        self.pg_traceback = pg_traceback

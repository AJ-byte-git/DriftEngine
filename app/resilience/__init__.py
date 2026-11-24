"""
app/resilience
──────────────
Resilience patterns (docs/extended-features/plan.md § Layer 7):

- ``retry``              — exponential backoff with full jitter for transient errors.
- ``circuit_breaker``    — Redis-backed CLOSED/OPEN/HALF_OPEN breaker per LLM/embedding provider.
- ``connectivity_guard`` — one-shot ``SELECT 1`` liveness probe of the primary pool.
"""

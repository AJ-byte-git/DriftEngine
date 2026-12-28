"""
app/observability/metrics.py
────────────────────────────
Prometheus metrics (docs/extended-features/plan.md § Layer 8).

The API and the worker are separate processes.  Each serves its own registry, so a
metric is only listed by the process that records it: ``API_REGISTRY`` on the API's
``GET /metrics``, ``WORKER_REGISTRY`` on the worker's ``worker_metrics_port``.

Labels whose values come from clients (``source_id``, ``table``) take at most
``metrics_max_label_values`` distinct values per metric; later ones are counted as
``other``.

The slots go to whichever values arrive first and are freed only by a restart, so a
client sending junk ``X-Source-ID`` values or table names can push real ones into
``other``.  Accepted for a local deployment: totals stay right and memory stays
bounded, only the per-source and per-table breakdown is lost.

No function here raises.
"""

from __future__ import annotations

import asyncio
import functools
import logging
import time
from contextlib import contextmanager
from typing import Any, Callable, Iterator

from prometheus_client import (
    CollectorRegistry,
    Counter,
    Gauge,
    Histogram,
    ProcessCollector,
    start_http_server,
)

from app.config import settings

logger = logging.getLogger(__name__)

API_REGISTRY = CollectorRegistry()
WORKER_REGISTRY = CollectorRegistry()

for _registry in (API_REGISTRY, WORKER_REGISTRY):
    ProcessCollector(registry=_registry)

_API = (API_REGISTRY,)
_WORKER = (WORKER_REGISTRY,)
_BOTH = (API_REGISTRY, WORKER_REGISTRY)

# LLM calls take tens of seconds when a provider is slow.
_SECONDS = (0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0, 25.0, 60.0, 120.0, 300.0)


def _metric(kind: type, registries: tuple, name: str, doc: str, labels: tuple = (), **kw: Any):
    metric = kind(name, doc, labels, registry=None, **kw)
    for registry in registries:
        registry.register(metric)
    return metric


# ── API process ───────────────────────────────────────────────────────────────

REQUESTS = _metric(
    Counter, _API, "ingestion_requests_total",
    "Requests to POST /ingest and /ingest/sync, by HTTP status code.",
    ("source_id", "status"))
QUEUE_DEPTH = _metric(
    Gauge, _API, "queue_depth", "Jobs queued or running (lag + pending of the worker streams).")
QUEUE_DELAYED = _metric(
    Gauge, _API, "queue_delayed_jobs", "Jobs waiting to be retried after DB_UNAVAILABLE.")
CIRCUIT_STATE = _metric(
    Gauge, _API, "circuit_breaker_state", "0 = CLOSED, 1 = OPEN, 2 = HALF_OPEN.", ("provider",))
REPLICA_LAG = _metric(
    Gauge, _API, "replica_lag_seconds", "How far the read pool is behind the primary.")

# ── Worker process ────────────────────────────────────────────────────────────

LATENCY = _metric(
    Histogram, _WORKER, "ingestion_latency_seconds", "Time from enqueue to the job's end.",
    ("source_id", "terminal_status"), buckets=_SECONDS)
DRIFT = _metric(
    Counter, _WORKER, "drift_events_total", "Payload keys inspected, by drift type.",
    ("table", "drift_type"))
DLQ = _metric(
    Counter, _WORKER, "dlq_entries_total", "Rows written to the dead-letter queue.",
    ("table", "failure_reason"))
DLQ_WRITE_FAILURES = _metric(
    Counter, _WORKER, "dlq_write_failures_total",
    "Dead-letter rows that could not be written (terminal_reason DLQ_WRITE_FAILED).",
    ("table", "failure_reason"))
HEALING = _metric(
    Counter, _WORKER, "healing_attempts_total",
    "Self-healing attempts: success, failed (another follows) or exhausted.",
    ("table", "outcome"))
CACHE_HITS = _metric(
    Counter, _WORKER, "cache_hits_total", "Cache lookups answered from Redis.",
    ("cache_key_type",))
CACHE_MISSES = _metric(
    Counter, _WORKER, "cache_misses_total", "Cache lookups that went to the database.",
    ("cache_key_type",))
PARTITIONS = _metric(
    Counter, _WORKER, "db_partition_events_total",
    "Times the connectivity guard found the primary unreachable.")
WORKERS_ACTIVE = _metric(Gauge, _WORKER, "worker_active_count", "Workers running a job now.")
WORKERS_TOTAL = _metric(Gauge, _WORKER, "worker_count", "Configured workers.")

# ── Both (POST /dashboard/analysis calls Gemini in the API) ───────────────────

LLM_CALLS = _metric(
    Counter, _BOTH, "llm_calls_total",
    "Provider calls: success, empty, error, missing_key or circuit_open.",
    ("provider", "call_type", "outcome"))
LLM_SECONDS = _metric(
    Histogram, _BOTH, "llm_call_duration_seconds", "Duration of provider calls that were made.",
    ("provider", "call_type"), buckets=_SECONDS)


# ── Label cap ─────────────────────────────────────────────────────────────────

OTHER = "other"

_seen: dict[tuple[str, str], set[str]] = {}


def capped(metric: str, label: str, value: str | None) -> str:
    """*value*, or ``other`` once *metric* has its limit of values for *label*."""
    value = str(value)[:64] if value else "unknown"
    seen = _seen.setdefault((metric, label), set())
    if value in seen:
        return value
    if len(seen) >= settings.metrics_max_label_values:
        return OTHER
    seen.add(value)
    return value


# ── Recording ─────────────────────────────────────────────────────────────────

def _safe(record: Callable[..., None]) -> Callable[..., None]:
    @functools.wraps(record)
    def guarded(*args: Any, **kwargs: Any) -> None:
        try:
            record(*args, **kwargs)
        except Exception as exc:  # noqa: BLE001 — a metric must not fail a request or job
            logger.debug("metrics: %s failed (%s)", record.__name__, type(exc).__name__)

    return guarded


@_safe
def record_request(source_id: str | None, status_code: int) -> None:
    REQUESTS.labels(capped("requests", "source_id", source_id), str(status_code)).inc()


@_safe
def record_latency(source_id: str, terminal_status: str, seconds: float) -> None:
    LATENCY.labels(
        capped("latency", "source_id", source_id), terminal_status
    ).observe(max(0.0, seconds))


@_safe
def record_drift(table: str, drift_type: str) -> None:
    DRIFT.labels(capped("drift", "table", table), drift_type).inc()


@_safe
def record_dlq(table: str, failure_reason: str) -> None:
    DLQ.labels(capped("dlq", "table", table), failure_reason).inc()


@_safe
def record_dlq_write_failure(table: str, failure_reason: str) -> None:
    DLQ_WRITE_FAILURES.labels(
        capped("dlq_write_failures", "table", table), failure_reason
    ).inc()


@_safe
def record_healing(table: str, outcome: str) -> None:
    HEALING.labels(capped("healing", "table", table), outcome).inc()


@_safe
def record_cache(cache_key_type: str, hit: bool) -> None:
    (CACHE_HITS if hit else CACHE_MISSES).labels(cache_key_type).inc()


@_safe
def record_partition() -> None:
    PARTITIONS.inc()


@_safe
def job_started() -> None:
    WORKERS_ACTIVE.inc()


@_safe
def job_ended() -> None:
    WORKERS_ACTIVE.dec()


@_safe
def set_worker_count(count: int) -> None:
    WORKERS_TOTAL.set(count)


@_safe
def record_llm(provider: str, call_type: str, outcome: str, seconds: float | None = None) -> None:
    LLM_CALLS.labels(provider, call_type, outcome).inc()
    if seconds is not None:
        LLM_SECONDS.labels(provider, call_type).observe(seconds)


class LLMCall:
    """What a ``llm_call`` block reports.  Set ``outcome`` to override "success"."""

    outcome = "success"


@contextmanager
def llm_call(
    provider: str, call_type: str, *, missing_key: tuple[type[BaseException], ...] = ()
) -> Iterator[LLMCall]:
    """Count and time one provider call.  *missing_key* errors mean no call was made."""
    call = LLMCall()
    started = time.perf_counter()
    try:
        yield call
    except missing_key:
        record_llm(provider, call_type, "missing_key")
        raise
    except Exception:
        record_llm(provider, call_type, "error", time.perf_counter() - started)
        raise
    else:
        record_llm(provider, call_type, call.outcome, time.perf_counter() - started)


# ── Worker endpoint ───────────────────────────────────────────────────────────

def start_worker_server(port: int, host: str) -> Any | None:
    """Serve ``WORKER_REGISTRY`` on a background thread.  None if it is off or cannot start."""
    if not port:
        return None
    try:
        server, _thread = start_http_server(port, addr=host, registry=WORKER_REGISTRY)
    except Exception as exc:  # noqa: BLE001 — the worker runs without it
        logger.error(
            "worker metrics not served: cannot listen on %s:%d (%s: %s)",
            host, port, type(exc).__name__, exc,
        )
        return None
    logger.info("worker metrics on http://%s:%d/metrics", host, port)
    return server


async def stop_worker_server(server: Any | None) -> None:
    if server is None:
        return
    try:
        await asyncio.to_thread(server.shutdown)
        server.server_close()
    except Exception as exc:  # noqa: BLE001
        logger.debug("worker metrics server not stopped cleanly (%s)", type(exc).__name__)

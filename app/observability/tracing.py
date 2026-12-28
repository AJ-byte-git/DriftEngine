"""
app/observability/tracing.py
────────────────────────────
OpenTelemetry tracing.  ``setup()`` is called by the two process entry points (the
API's lifespan and the worker manager); until then every function here does nothing.

Locally spans go to stdout, one JSON object per line.  In production, replace the
``ConsoleSpanExporter`` in ``_console_exporter`` with an ``OTLPSpanExporter``
(Jaeger, Tempo or any OTLP backend).  No instrumentation changes with it.

One trace per ingest request:

    POST /ingest            (API)
      queue.enqueue         (API)     its context travels in the stream entry
        job.process         (worker)
          agent.{node}      (worker)

Nothing here raises, and no span carries an exception message or a payload value.
"""

from __future__ import annotations

import logging
import os
import sys
from contextlib import contextmanager
from contextvars import ContextVar
from typing import Any, Iterator

from opentelemetry import context as otel_context
from opentelemetry import trace
from opentelemetry.context import Context
from opentelemetry.sdk.resources import Resource
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import (
    BatchSpanProcessor,
    ConsoleSpanExporter,
    SimpleSpanProcessor,
    SpanExporter,
)
from opentelemetry.trace import Span, SpanKind, Status, StatusCode
from opentelemetry.trace.propagation.tracecontext import TraceContextTextMapPropagator

from app.config import settings

logger = logging.getLogger(__name__)

_PROPAGATOR = TraceContextTextMapPropagator()

_provider: TracerProvider | None = None

# While a graph node runs: one entry per memory-table write, True if it worked.
write_log: ContextVar[list[bool] | None] = ContextVar("write_log", default=None)


def _failed(what: str, exc: BaseException) -> None:
    logger.debug("tracing: %s failed (%s)", what, type(exc).__name__)


def _console_exporter() -> SpanExporter:
    # out= is passed here because the class binds sys.stdout when it is imported.
    return ConsoleSpanExporter(
        out=sys.stdout, formatter=lambda span: span.to_json(indent=None) + os.linesep
    )


def setup(service_name: str, exporter: SpanExporter | None = None, *, batch: bool = True) -> None:
    """Start exporting spans.  *exporter* and *batch* are for tests.

    With ``batch`` the export runs on a background thread, so a slow or broken
    exporter cannot delay the event loop.
    """
    global _provider
    try:
        if exporter is None and settings.tracing_exporter == "none":
            return
        shutdown()
        provider = TracerProvider(resource=Resource.create({"service.name": service_name}))
        processor = BatchSpanProcessor if batch else SimpleSpanProcessor
        provider.add_span_processor(processor(exporter or _console_exporter()))
        _provider = provider
    except Exception as exc:  # noqa: BLE001 — the process must start without tracing
        logger.error("tracing: not started (%s: %s)", type(exc).__name__, exc)


def shutdown() -> None:
    """Flush the pending spans and stop."""
    global _provider
    provider, _provider = _provider, None
    if provider is None:
        return
    try:
        provider.shutdown()
    except Exception as exc:  # noqa: BLE001
        _failed("shutdown", exc)


@contextmanager
def span(
    name: str,
    *,
    kind: SpanKind = SpanKind.INTERNAL,
    attributes: dict[str, Any] | None = None,
    parent: Context | None = None,
) -> Iterator[Span]:
    """A span around the block, child of the current one unless *parent* is given.

    Exceptions from the block pass through unchanged; the span records their type.
    """
    current: Span = trace.INVALID_SPAN
    token = None
    if _provider is not None:
        try:
            current = _provider.get_tracer("driftengine").start_span(
                name, context=parent, kind=kind, attributes=_clean(attributes)
            )
            token = otel_context.attach(trace.set_span_in_context(current, parent))
        except Exception as exc:  # noqa: BLE001
            _failed(f"start of {name}", exc)
    try:
        yield current
    except BaseException as exc:
        try:
            current.set_status(Status(StatusCode.ERROR, type(exc).__name__))
        except Exception as failure:  # noqa: BLE001
            _failed("set_status", failure)
        raise
    finally:
        if token is not None:
            otel_context.detach(token)
        try:
            current.end()
        except Exception as exc:  # noqa: BLE001
            _failed(f"end of {name}", exc)


def _clean(attributes: dict[str, Any] | None) -> dict[str, Any]:
    return {k: v for k, v in (attributes or {}).items() if v is not None}


def set_attributes(target: Span, attributes: dict[str, Any]) -> None:
    """Set *attributes* on *target*; None values are left out."""
    try:
        target.set_attributes(_clean(attributes))
    except Exception as exc:  # noqa: BLE001
        _failed("set_attributes", exc)


def set_current(attributes: dict[str, Any]) -> None:
    set_attributes(trace.get_current_span(), attributes)


def add_event(name: str, attributes: dict[str, Any]) -> None:
    """Add an event to the current span."""
    try:
        trace.get_current_span().add_event(name, _clean(attributes))
    except Exception as exc:  # noqa: BLE001
        _failed("add_event", exc)


def inject() -> str:
    """The current span's W3C ``traceparent``, or "" if there is none."""
    try:
        carrier: dict[str, str] = {}
        _PROPAGATOR.inject(carrier)
        return carrier.get("traceparent", "")
    except Exception as exc:  # noqa: BLE001
        _failed("inject", exc)
        return ""


def extract(traceparent: str) -> Context:
    """The context to give ``span(parent=...)``; an empty one starts a new trace."""
    try:
        return _PROPAGATOR.extract({"traceparent": traceparent}, context=Context())
    except Exception as exc:  # noqa: BLE001
        _failed("extract", exc)
        return Context()


def record_store_write(ok: bool) -> None:
    """Count one write to a memory table towards the running node's span."""
    log = write_log.get()
    if log is not None:
        log.append(ok)

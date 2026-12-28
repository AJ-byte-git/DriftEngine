"""
app/observability
─────────────────
Tracing and metrics (docs/extended-features/plan.md § Layer 8).

    tracing  — OpenTelemetry spans, and the trace context carried through the queue
    metrics  — Prometheus metrics of the API and the worker process
    nodes    — the span and metrics of each graph node
    http     — the API's ingest middleware and ``GET /metrics``

Two rules hold everywhere:

- A failure here never fails a request or a job.
- No payload value goes into a span or a metric.  Exception messages can quote
  values, so spans record only the exception's type.
"""

"""
app/observability/http.py
─────────────────────────
The API's side of observability:

- ``IngestMiddleware``: the root span of each ingest request and
  ``ingestion_requests_total``.
- ``GET /metrics``.  Queue depth, circuit state and replica lag are shared state, so
  they are read when Prometheus asks.  One that cannot be read is NaN, not stale.
"""

from __future__ import annotations

import asyncio
import logging
import math

from fastapi import APIRouter, Response
from opentelemetry.context import Context
from prometheus_client import CONTENT_TYPE_LATEST, generate_latest
from starlette.types import ASGIApp, Message, Receive, Scope, Send

from app.cache import get_redis
from app.gateway import REDIS_OP_TIMEOUT_S
from app.gateway.backpressure import get_queue_stats
from app.observability import metrics, tracing
from app.resilience.circuit_breaker import PROVIDERS, key
from app.routers.read_api import replica_lag_ms

logger = logging.getLogger(__name__)

_INGEST_PATHS = frozenset({"/ingest", "/ingest/sync"})
_STATE_VALUES = {None: 0, "CLOSED": 0, "OPEN": 1, "HALF_OPEN": 2}


class IngestMiddleware:
    """Plain ASGI, so that the span is current in the route and covers its response.

    The route puts the source in ``request.state.source_id`` once it knows it.
    """

    def __init__(self, app: ASGIApp) -> None:
        self.app = app

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if (scope["type"] != "http" or scope["method"] != "POST"
                or scope["path"] not in _INGEST_PATHS):
            await self.app(scope, receive, send)
            return

        status_code = 500                       # unless a response is started

        async def capture(message: Message) -> None:
            nonlocal status_code
            if message["type"] == "http.response.start":
                status_code = message["status"]
            await send(message)

        # A new trace: a client's traceparent header is not trusted.
        with tracing.span(
            f"POST {scope['path']}", kind=tracing.SpanKind.SERVER, parent=Context(),
            attributes={"http.method": "POST", "http.route": scope["path"]},
        ) as span:
            try:
                await self.app(scope, receive, capture)
            finally:
                source_id = scope.get("state", {}).get("source_id")
                tracing.set_attributes(
                    span, {"http.status_code": status_code, "job.source_id": source_id})
                metrics.record_request(source_id, status_code)


async def _refresh_queue_and_circuits() -> None:
    try:
        stats = await asyncio.wait_for(get_queue_stats(), REDIS_OP_TIMEOUT_S)
        states = await asyncio.wait_for(
            get_redis().mget([key(p, "state") for p in PROVIDERS]), REDIS_OP_TIMEOUT_S)
        depth = sum(s["depth"] for s in stats)
        delayed = sum(s["delayed"] for s in stats)
        values = [_STATE_VALUES.get(state, 0) for state in states]
    except Exception as exc:  # noqa: BLE001 — Redis is unavailable
        logger.debug("metrics: queue and circuit state not read (%s)", type(exc).__name__)
        depth = delayed = math.nan
        values = [math.nan] * len(PROVIDERS)
    metrics.QUEUE_DEPTH.set(depth)
    metrics.QUEUE_DELAYED.set(delayed)
    for provider, value in zip(PROVIDERS, values):
        metrics.CIRCUIT_STATE.labels(provider).set(value)


async def _refresh_replica_lag() -> None:
    lag_ms = await replica_lag_ms()             # -1 if unmeasurable; never raises
    metrics.REPLICA_LAG.set(math.nan if lag_ms < 0 else lag_ms / 1000)


router = APIRouter()


@router.get("/metrics", summary="Prometheus metrics of the API process", tags=["observability"])
async def read_metrics() -> Response:
    for result in await asyncio.gather(
        _refresh_queue_and_circuits(), _refresh_replica_lag(), return_exceptions=True
    ):
        if isinstance(result, BaseException):
            logger.warning("metrics: refresh failed (%s)", type(result).__name__)
    return Response(generate_latest(metrics.API_REGISTRY), media_type=CONTENT_TYPE_LATEST)

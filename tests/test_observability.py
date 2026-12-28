"""
tests/test_observability.py
───────────────────────────
Extended-architecture Phase 7: metrics, the label cap, tracing, trace propagation
through the queue, and that broken telemetry fails nothing.

Real Redis (DB 15) and Postgres (etl_test).  LLM and embedding providers are stubbed.
Metrics are process-wide, so counters are asserted as differences.
"""

from __future__ import annotations

import json
import logging
import math
import socket
from contextlib import contextmanager
from unittest.mock import AsyncMock
from uuid import uuid4

import httpx
import pytest
from opentelemetry.sdk.trace.export import SpanExporter
from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter
from prometheus_client import generate_latest

from app import cache
from app.agent import llm_agent
from app.cache import get_redis, schema_cache
from app.config import settings
from app.db.connection import get_connection
from app.healing import loop as healing
from app.main import app
from app.observability import metrics, tracing
from app.observability.nodes import instrumented
from app.queue.streams import assign_worker, delayed_set_name, worker_stream_name
from app.resilience.circuit_breaker import key as circuit_key
from app.semantic import embeddings
from app.workers.graph_worker import GraphWorker, Job

from tests.conftest import MOCK_EMBED_VECTOR
from tests.test_connectivity_guard import dead_primary, live_primary  # noqa: F401 — fixtures
from tests.test_workers import table  # noqa: F401 — fixture

SECRET = "s3cret-payload-value"


# ═══════════════════════════════════════════════════════════════════════════════
# Helpers
# ═══════════════════════════════════════════════════════════════════════════════

def api(name: str, **labels) -> float:
    return metrics.API_REGISTRY.get_sample_value(name, labels) or 0.0


def worker(name: str, **labels) -> float:
    return metrics.WORKER_REGISTRY.get_sample_value(name, labels) or 0.0


@pytest.fixture(autouse=True)
def _fresh_label_caps(monkeypatch):
    monkeypatch.setattr(metrics, "_seen", {})


@pytest.fixture
def spans():
    exporter = InMemorySpanExporter()
    tracing.setup("test", exporter, batch=False)
    try:
        yield exporter
    finally:
        tracing.shutdown()


class BrokenExporter(SpanExporter):
    calls = 0

    def export(self, batch):
        BrokenExporter.calls += 1
        raise RuntimeError("the collector is gone")

    def shutdown(self):
        raise RuntimeError("and will not close")


@contextmanager
def _listening_socket():
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        sock.listen()
        yield sock.getsockname()[1]


def _client() -> httpx.AsyncClient:
    return httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://localhost")


async def _ingest(client, table_name: str, payload: dict, source: str = "obs") -> str:
    response = await client.post(
        "/ingest", json={"table": table_name, "payload": payload},
        headers={"X-Source-ID": source})
    assert response.status_code == 202, response.text
    return response.json()["job_id"]


async def _run_one(table_name: str) -> None:
    assert await GraphWorker(assign_worker(table_name), "test").step() is True


def _by_name(exporter) -> dict:
    return {span.name: span for span in exporter.get_finished_spans()}


# ═══════════════════════════════════════════════════════════════════════════════
# Label cap
# ═══════════════════════════════════════════════════════════════════════════════

class TestLabelCap:

    def test_values_past_the_limit_become_other(self, monkeypatch):
        monkeypatch.setattr(settings, "metrics_max_label_values", 2)
        assert [metrics.capped("m", "table", v) for v in ("a", "b", "c", "a", "d", "b")] == [
            "a", "b", "other", "a", "other", "b"]

    def test_each_metric_has_its_own_limit(self, monkeypatch):
        monkeypatch.setattr(settings, "metrics_max_label_values", 1)
        assert metrics.capped("m1", "table", "a") == "a"
        assert metrics.capped("m2", "table", "b") == "b"
        assert metrics.capped("m1", "table", "b") == "other"

    def test_missing_and_oversized_values(self):
        assert metrics.capped("m", "source_id", None) == "unknown"
        assert metrics.capped("m", "source_id", "x" * 500) == "x" * 64

    @pytest.mark.parametrize("record, registry, sample, label, extra", [
        (lambda v: metrics.record_request(v, 202), "API", "ingestion_requests_total",
         "source_id", {"status": "202"}),
        (lambda v: metrics.record_latency(v, "SUCCESS", 1.0), "WORKER",
         "ingestion_latency_seconds_count", "source_id", {"terminal_status": "SUCCESS"}),
        (lambda v: metrics.record_drift(v, "NEW_SCALAR"), "WORKER", "drift_events_total",
         "table", {"drift_type": "NEW_SCALAR"}),
        (lambda v: metrics.record_dlq(v, "TYPE_CONFLICT"), "WORKER", "dlq_entries_total",
         "table", {"failure_reason": "TYPE_CONFLICT"}),
        (lambda v: metrics.record_dlq_write_failure(v, "TYPE_CONFLICT"), "WORKER",
         "dlq_write_failures_total", "table", {"failure_reason": "TYPE_CONFLICT"}),
        (lambda v: metrics.record_healing(v, "success"), "WORKER", "healing_attempts_total",
         "table", {"outcome": "success"}),
    ])
    def test_every_client_supplied_label_is_capped(
        self, monkeypatch, record, registry, sample, label, extra
    ):
        monkeypatch.setattr(settings, "metrics_max_label_values", 1)
        read = api if registry == "API" else worker
        first, second = f"cap-{uuid4().hex[:8]}", f"cap-{uuid4().hex[:8]}"
        other = read(sample, **{label: "other"}, **extra)
        record(first)
        record(second)
        assert read(sample, **{label: first}, **extra) == 1
        assert read(sample, **{label: second}, **extra) == 0
        assert read(sample, **{label: "other"}, **extra) == other + 1


# ═══════════════════════════════════════════════════════════════════════════════
# Tracing
# ═══════════════════════════════════════════════════════════════════════════════

class TestTracing:

    def test_does_nothing_until_set_up(self):
        tracing.shutdown()
        with tracing.span("x") as span:
            assert not span.is_recording()
            assert tracing.inject() == ""

    def test_context_survives_a_string_round_trip(self, spans):
        with tracing.span("producer"):
            traceparent = tracing.inject()
        with tracing.span("consumer", parent=tracing.extract(traceparent)):
            pass
        producer, consumer = _by_name(spans)["producer"], _by_name(spans)["consumer"]
        assert consumer.context.trace_id == producer.context.trace_id
        assert consumer.parent.span_id == producer.context.span_id

    @pytest.mark.parametrize("traceparent", ["", "rubbish", "00-zz-zz-01"])
    def test_a_bad_traceparent_starts_a_new_trace(self, spans, traceparent):
        with tracing.span("outer"):
            with tracing.span("job", parent=tracing.extract(traceparent)):
                pass
        assert _by_name(spans)["job"].parent is None

    def test_an_exception_passes_through_and_only_its_type_is_recorded(self, spans):
        with pytest.raises(ValueError, match=SECRET):
            with tracing.span("x"):
                raise ValueError(SECRET)
        span = _by_name(spans)["x"]
        assert span.status.description == "ValueError"
        assert SECRET not in span.to_json()

    def test_console_spans_are_one_json_object_per_line(self, capsys):
        tracing.setup("test", batch=False)
        try:
            with tracing.span("a", attributes={"n": 1}):
                pass
            with tracing.span("b"):
                pass
        finally:
            tracing.shutdown()
        lines = [line for line in capsys.readouterr().out.splitlines() if line.startswith("{")]
        assert [json.loads(line)["name"] for line in lines] == ["a", "b"]

    def test_the_exporter_can_be_turned_off(self, monkeypatch):
        monkeypatch.setattr(settings, "tracing_exporter", "none")
        tracing.setup("test")
        with tracing.span("x") as span:
            assert not span.is_recording()

    @pytest.mark.parametrize("batch", [False, True])
    def test_a_broken_exporter_does_not_reach_the_caller(self, batch):
        logging.getLogger("opentelemetry").setLevel(logging.CRITICAL)
        calls = BrokenExporter.calls
        tracing.setup("test", BrokenExporter(), batch=batch)
        try:
            with tracing.span("x"):
                done = True
        finally:
            tracing.shutdown()
            logging.getLogger("opentelemetry").setLevel(logging.NOTSET)
        assert done and BrokenExporter.calls > calls

    def test_a_broken_tracer_does_not_reach_the_caller(self, spans, monkeypatch):
        def broken(*args, **kwargs):
            raise RuntimeError("no tracer")

        monkeypatch.setattr(tracing._provider, "get_tracer", broken)
        with tracing.span("x") as span:
            tracing.set_attributes(span, {"a": 1})
            tracing.add_event("e", {})
        assert spans.get_finished_spans() == ()


# ═══════════════════════════════════════════════════════════════════════════════
# Recording points
# ═══════════════════════════════════════════════════════════════════════════════

def _llm(provider: str, outcome: str, call_type: str = "self_heal") -> float:
    return worker("llm_calls_total", provider=provider, call_type=call_type, outcome=outcome)


class TestLLMMetrics:

    async def test_success_error_and_duration(self, monkeypatch):
        monkeypatch.setattr(llm_agent, "_call_groq", AsyncMock(side_effect=RuntimeError("down")))
        monkeypatch.setattr(llm_agent, "_call_gemini", AsyncMock(return_value="SELECT 1"))
        errors, successes = _llm("groq", "error"), _llm("gemini_llm", "success")
        durations = worker("llm_call_duration_seconds_count",
                           provider="gemini_llm", call_type="self_heal")
        await llm_agent._invoke_llm("prompt", call_type="self_heal")
        assert _llm("groq", "error") == errors + 1
        assert _llm("gemini_llm", "success") == successes + 1
        assert worker("llm_call_duration_seconds_count",
                      provider="gemini_llm", call_type="self_heal") == durations + 1

    async def test_each_public_call_names_its_type(self, monkeypatch):
        invoke = AsyncMock(return_value="SELECT 1")
        monkeypatch.setattr(llm_agent, "_invoke_llm", invoke)
        await llm_agent.generate_self_heal_sql("t", [], "INSERT", "err", "tb", [])
        assert invoke.await_args.kwargs == {"call_type": "self_heal"}

    async def test_empty_answer(self, monkeypatch):
        monkeypatch.setattr(llm_agent, "_call_groq", AsyncMock(return_value="```sql\n```"))
        before = _llm("groq", "empty")
        with pytest.raises(llm_agent.LLMEmptyResponseError):
            await llm_agent._invoke_llm("prompt", call_type="self_heal")
        assert _llm("groq", "empty") == before + 1

    async def test_missing_key_is_not_timed(self, monkeypatch):
        monkeypatch.setattr(settings, "groq_api_key", "")
        monkeypatch.setattr(settings, "gemini_api_key", "")
        before = _llm("groq", "missing_key")
        timed = worker("llm_call_duration_seconds_count", provider="groq", call_type="self_heal")
        with pytest.raises(llm_agent.LLMUnavailableError):
            await llm_agent._invoke_llm("prompt", call_type="self_heal")
        assert _llm("groq", "missing_key") == before + 1
        assert worker("llm_call_duration_seconds_count",
                      provider="groq", call_type="self_heal") == timed

    async def test_open_circuit(self, monkeypatch):
        import time

        for provider in ("groq", "gemini_llm"):
            await get_redis().set(circuit_key(provider, "state"), "OPEN")
            await get_redis().set(circuit_key(provider, "opened_at"), time.time())
        before = _llm("groq", "circuit_open"), _llm("gemini_llm", "circuit_open")
        with pytest.raises(llm_agent.LLMCircuitOpenError):
            await llm_agent._invoke_llm("prompt", call_type="self_heal")
        assert (_llm("groq", "circuit_open"), _llm("gemini_llm", "circuit_open")) == (
            before[0] + 1, before[1] + 1)

    async def test_embedding_calls(self, monkeypatch):
        def count(outcome):
            return _llm("gemini_embedding", outcome, call_type="embedding")

        monkeypatch.setattr(embeddings, "_embed_gemini", AsyncMock(return_value=MOCK_EMBED_VECTOR))
        successes, errors = count("success"), count("error")
        await embeddings.embed("text")
        monkeypatch.setattr(embeddings, "_embed_gemini", AsyncMock(side_effect=ValueError("x")))
        with pytest.raises(embeddings.EmbeddingUnavailableError):
            await embeddings.embed("text")
        assert (count("success"), count("error")) == (successes + 1, errors + 1)


class TestCacheMetrics:

    async def test_hits_and_misses(self, spans):
        hits = worker("cache_hits_total", cache_key_type="schema")
        misses = worker("cache_misses_total", cache_key_type="schema")
        with tracing.span("reader"):
            assert await schema_cache.get_schema("obs_cache") is None
            await schema_cache.set_schema("obs_cache", {"a": "text"})
            assert await schema_cache.get_schema("obs_cache") == {"a": "text"}
        assert worker("cache_hits_total", cache_key_type="schema") == hits + 1
        assert worker("cache_misses_total", cache_key_type="schema") == misses + 1
        events = _by_name(spans)["reader"].events
        assert [e.attributes["cache.hit"] for e in events] == [False, True]
        await cache.close_redis()


class TestDeadLetterMetrics:

    async def test_a_written_row_is_counted(self, table, live_primary):
        labels = {"table": table, "failure_reason": "TYPE_CONFLICT"}
        result = await healing.dead_letter(table, {"a": 1}, "TYPE_CONFLICT", "why")
        assert result["terminal_reason"] == "why"
        assert worker("dlq_entries_total", **labels) == 1
        assert worker("dlq_write_failures_total", **labels) == 0

    async def test_a_rejected_write_is_counted_once(self, table, live_primary):
        labels = {"table": table, "failure_reason": "TYPE_CONFLICT"}
        # PostgreSQL JSONB cannot hold NUL, so the INSERT fails.
        result = await healing.dead_letter(table, {"a": "\x00"}, "TYPE_CONFLICT", "why")
        assert result["terminal_reason"] == "DLQ_WRITE_FAILED: why"
        assert worker("dlq_write_failures_total", **labels) == 1
        assert worker("dlq_entries_total", **labels) == 0

    async def test_no_connection_is_counted(self, monkeypatch):
        def unreachable():
            raise OSError("no database")

        monkeypatch.setattr(healing, "get_connection", unreachable)
        labels = {"table": f"obs_{uuid4().hex[:8]}", "failure_reason": "LLM_UNAVAILABLE"}
        result = await healing.dead_letter(labels["table"], {}, "LLM_UNAVAILABLE", "why")
        assert result["terminal_reason"].startswith("DLQ_WRITE_FAILED: ")
        assert worker("dlq_write_failures_total", **labels) == 1


class TestNodeTelemetry:

    @pytest.mark.parametrize("terminal, outcome", [
        ("SUCCESS", "success"), ("DLQ", "exhausted"), (None, "failed")])
    async def test_healing_attempts(self, spans, terminal, outcome):
        async def healed(state):
            return {**state, "heal_attempts": 1, "terminal_status": terminal}

        name = f"obs_{uuid4().hex[:8]}"
        await instrumented("healing", healed)({"target_table": name, "heal_attempts": 0})
        assert worker("healing_attempts_total", table=name, outcome=outcome) == 1
        assert _by_name(spans)["agent.healing"].attributes["healing.attempts"] == 1

    async def test_a_bypass_is_not_an_attempt(self):
        async def bypassed(state):
            return {**state, "terminal_status": "DLQ"}

        name = f"obs_{uuid4().hex[:8]}"
        await instrumented("healing", bypassed)({"target_table": name, "heal_attempts": 0})
        assert worker("healing_attempts_total", table=name, outcome="exhausted") == 0

    async def test_partition_events(self, spans):
        async def unreachable(state):
            return {**state, "db_reachable": False}

        before = worker("db_partition_events_total")
        await instrumented("connectivity_guard", unreachable)({})
        assert worker("db_partition_events_total") == before + 1
        attributes = _by_name(spans)["agent.connectivity_guard"].attributes
        assert attributes["db.reachable"] is False and attributes["db.latency_ms"] >= 0

    async def test_memory_writes_are_counted(self, spans):
        async def writes(state):
            tracing.record_store_write(True)
            tracing.record_store_write(False)
            return state

        await instrumented("memory", writes)({})
        attributes = _by_name(spans)["agent.memory"].attributes
        assert attributes["memory.records_written"] == 1
        assert attributes["memory.pgvector_ok"] is False

    async def test_a_node_exception_is_unchanged(self, spans):
        async def broken(state):
            raise KeyError(SECRET)

        with pytest.raises(KeyError, match=SECRET):
            await instrumented("ddl", broken)({})
        assert SECRET not in _by_name(spans)["agent.ddl"].to_json()

    async def test_an_observer_that_fails_leaves_the_result_alone(self):
        async def odd(state):
            return {"nothing": "the observer expects"}

        assert await instrumented("inspector", odd)({}) == {"nothing": "the observer expects"}


# ═══════════════════════════════════════════════════════════════════════════════
# API process
# ═══════════════════════════════════════════════════════════════════════════════

class TestApiProcess:

    async def test_requests_are_counted_by_source_and_status(self, table, monkeypatch, spans):
        monkeypatch.setattr(settings, "rate_limit_burst", 1)
        source = f"obs-{uuid4().hex[:8]}"

        def count(status, source_id=source):
            return api("ingestion_requests_total", source_id=source_id, status=status)

        unknown = count("415", "unknown")
        async with _client() as client:
            await _ingest(client, table, {"a": 1}, source)
            limited = await client.post(
                "/ingest", json={"table": table, "payload": {"a": 1}},
                headers={"X-Source-ID": source})
            refused = await client.post("/ingest", content=b"{}")
        assert (limited.status_code, refused.status_code) == (429, 415)
        assert (count("202"), count("429"), count("415", "unknown")) == (1, 1, unknown + 1)
        statuses = [s.attributes["http.status_code"]
                    for s in spans.get_finished_spans() if s.name == "POST /ingest"]
        assert statuses == [202, 429, 415]

    async def test_a_client_traceparent_is_ignored(self, table, spans):
        trace_id = "1" * 32
        async with _client() as client:
            await client.post(
                "/ingest", json={"table": table, "payload": {"a": 1}},
                headers={"traceparent": f"00-{trace_id}-{'2' * 16}-01"})
        root = _by_name(spans)["POST /ingest"]
        assert root.parent is None and format(root.context.trace_id, "032x") != trace_id

    async def test_other_routes_are_not_traced_or_counted(self, spans):
        before = generate_latest(metrics.API_REGISTRY).count(b"ingestion_requests_total{")
        async with _client() as client:
            await client.get("/health")
        assert spans.get_finished_spans() == ()
        assert generate_latest(metrics.API_REGISTRY).count(b"ingestion_requests_total{") == before

    async def test_metrics_endpoint_reads_shared_state(self, table):
        await get_redis().set(circuit_key("groq", "state"), "OPEN")
        await get_redis().set(circuit_key("gemini_llm", "state"), "HALF_OPEN")
        async with _client() as client:
            await _ingest(client, table, {"a": 1})
            response = await client.get("/metrics")
        assert response.status_code == 200
        assert response.headers["content-type"].startswith("text/plain")
        assert api("queue_depth") == 1 and api("queue_delayed_jobs") == 0
        assert [api("circuit_breaker_state", provider=p)
                for p in ("groq", "gemini_llm", "gemini_embedding")] == [1, 2, 0]
        assert api("replica_lag_seconds") == 0
        assert "queue_depth 1.0" in response.text
        assert "drift_events_total" not in response.text        # the worker's

    async def test_without_redis_the_gauges_are_nan(self, monkeypatch, live_primary):
        monkeypatch.setattr("app.db.connection.replica_pool", live_primary)
        monkeypatch.setattr(settings, "redis_url", "redis://localhost:1/15")
        cache._client = None
        async with _client() as client:
            response = await client.get("/metrics")
        assert response.status_code == 200
        assert math.isnan(api("queue_depth"))
        assert math.isnan(api("circuit_breaker_state", provider="groq"))

    async def test_broken_telemetry_does_not_fail_a_request(self, table, monkeypatch):
        def broken(*args, **kwargs):
            raise RuntimeError("metrics are broken")

        monkeypatch.setattr(metrics.REQUESTS, "labels", broken)
        tracing.setup("test", BrokenExporter(), batch=False)
        logging.getLogger("opentelemetry").setLevel(logging.CRITICAL)
        try:
            async with _client() as client:
                await _ingest(client, table, {"a": 1})
        finally:
            tracing.shutdown()
            logging.getLogger("opentelemetry").setLevel(logging.NOTSET)


# ═══════════════════════════════════════════════════════════════════════════════
# Through the queue into the worker
# ═══════════════════════════════════════════════════════════════════════════════

class TestEndToEnd:

    async def test_one_trace_from_the_request_to_every_node(self, table, spans):
        latency = worker("ingestion_latency_seconds_count",
                         source_id="obs", terminal_status="SUCCESS")
        async with _client() as client:
            job_id = await _ingest(client, table, {"note": SECRET, "qty": 3})
        await _run_one(table)

        by_name = _by_name(spans)
        nodes = ["connectivity_guard", "inspector", "ddl", "validation", "execution", "memory"]
        assert set(by_name) == {"POST /ingest", "queue.enqueue", "job.process",
                                *(f"agent.{n}" for n in nodes)}
        assert len({s.context.trace_id for s in by_name.values()}) == 1

        def parent(name):
            return by_name[name].parent.span_id

        assert parent("queue.enqueue") == by_name["POST /ingest"].context.span_id
        assert parent("job.process") == by_name["queue.enqueue"].context.span_id
        for node in nodes:
            assert parent(f"agent.{node}") == by_name["job.process"].context.span_id

        job = by_name["job.process"].attributes
        assert (job["job.id"], job["job.status"], job["table.name"]) == (job_id, "SUCCESS", table)
        inspector = by_name["agent.inspector"].attributes
        assert inspector["drift.types"] == ("NEW_SCALAR",)
        assert inspector["drift.item_count"] == 2
        assert by_name["agent.ddl"].attributes["ddl.proposal_count"] == 2
        assert by_name["agent.validation"].attributes["validation.passed"] is True
        execution = by_name["agent.execution"].attributes
        assert execution["execution.ddl_ok"] is execution["execution.insert_ok"] is True
        memory = by_name["agent.memory"].attributes
        assert memory["memory.records_written"] > 0 and memory["memory.pgvector_ok"] is True

        assert worker("drift_events_total", table=table, drift_type="NEW_SCALAR") == 2
        assert worker("ingestion_latency_seconds_count",
                      source_id="obs", terminal_status="SUCCESS") == latency + 1
        assert worker("worker_active_count") == 0

    async def test_no_payload_value_in_spans_or_metrics(self, table, spans, monkeypatch):
        monkeypatch.setattr(llm_agent, "_call_groq", AsyncMock(
            return_value=f"ALTER TABLE {table} ALTER COLUMN qty TYPE TEXT"))
        async with _client() as client:
            await _ingest(client, table, {"qty": 3, "note": SECRET})
            await _run_one(table)
            spans.clear()
            await _ingest(client, table, {"qty": SECRET, "extra": {"k": SECRET}})
            await _run_one(table)
            exposed = (await client.get("/metrics")).text

        by_name = _by_name(spans)
        assert by_name["job.process"].attributes["job.terminal_status"] == "DLQ"
        assert "agent.semantic" in by_name
        assert by_name["agent.ddl"].attributes["ddl.llm_used"] is True
        assert worker("dlq_entries_total", table=table, failure_reason="TYPE_CONFLICT") == 1
        for span in spans.get_finished_spans():
            assert SECRET not in span.to_json(), span.name
        assert SECRET not in exposed
        assert SECRET.encode() not in generate_latest(metrics.WORKER_REGISTRY)

    async def test_a_broken_exporter_and_broken_metrics_do_not_fail_a_job(
        self, table, monkeypatch
    ):
        def broken(*args, **kwargs):
            raise RuntimeError("metrics are broken")

        for metric in (metrics.DRIFT, metrics.LATENCY, metrics.LLM_CALLS):
            monkeypatch.setattr(metric, "labels", broken)
        monkeypatch.setattr(metrics.WORKERS_ACTIVE, "inc", broken)
        logging.getLogger("opentelemetry").setLevel(logging.CRITICAL)
        calls = BrokenExporter.calls
        tracing.setup("test", BrokenExporter(), batch=False)
        try:
            async with _client() as client:
                job_id = await _ingest(client, table, {"note": "hello"})
                await _run_one(table)
                job = (await client.get(f"/jobs/{job_id}")).json()
        finally:
            tracing.shutdown()
            logging.getLogger("opentelemetry").setLevel(logging.NOTSET)
        assert (job["status"], job["terminal_status"]) == ("SUCCESS", "SUCCESS")
        assert BrokenExporter.calls > calls

    async def test_a_job_without_a_traceparent_still_runs(self, table):
        tracing.shutdown()
        async with _client() as client:
            job_id = await _ingest(client, table, {"note": "hello"})
            entry = (await get_redis().xrange(worker_stream_name(assign_worker(table))))[0][1]
            assert "traceparent" not in entry
            await _run_one(table)
            assert (await client.get(f"/jobs/{job_id}")).json()["status"] == "SUCCESS"

    async def test_a_requeued_job_keeps_its_trace(
        self, table, spans, dead_primary, monkeypatch
    ):
        monkeypatch.setattr("app.queue.jobs._ROW_INSERT_TIMEOUT_S", 0.2)
        monkeypatch.setattr(settings, "guard_timeout_s", 0.2)
        async with _client() as client:
            await _ingest(client, table, {"a": 1})
        sent = (await get_redis().xrange(worker_stream_name(assign_worker(table))))[0][1]
        await _run_one(table)                       # DB_UNAVAILABLE → delayed set
        member = json.loads(
            (await get_redis().zrange(delayed_set_name(assign_worker(table)), 0, -1))[0])
        later = dict(zip(member[::2], member[1::2]))
        assert later["traceparent"] == sent["traceparent"] != ""
        assert Job.parse("1-0", later, 1).traceparent == sent["traceparent"]


class TestIdempotentEnqueue:

    async def test_the_key_is_still_recorded(self, table, spans):
        """The idempotency arguments sit after the new traceparent argument."""
        headers = {"X-Source-ID": "obs", "X-Idempotency-Key": uuid4().hex}
        body = {"table": table, "payload": {"a": 1}}
        async with _client() as client:
            first = await client.post("/ingest", json=body, headers=headers)
            second = await client.post("/ingest", json=body, headers=headers)
        assert first.json()["job_id"] == second.json()["job_id"]
        assert second.headers["Idempotent-Replayed"] == "true"


# ═══════════════════════════════════════════════════════════════════════════════
# Worker endpoint
# ═══════════════════════════════════════════════════════════════════════════════

class TestWorkerEndpoint:

    async def test_serves_the_worker_registry(self):
        with _listening_socket() as port:
            pass
        server = metrics.start_worker_server(port, "127.0.0.1")
        try:
            async with httpx.AsyncClient(trust_env=False) as client:
                text = (await client.get(f"http://127.0.0.1:{port}/metrics")).text
        finally:
            await metrics.stop_worker_server(server)
        assert "drift_events_total" in text and "worker_active_count" in text
        assert "queue_depth" not in text

    async def test_a_taken_port_is_logged_and_ignored(self, caplog):
        with _listening_socket() as port:
            assert metrics.start_worker_server(port, "127.0.0.1") is None
        assert "worker metrics not served" in caplog.text
        await metrics.stop_worker_server(None)

    def test_port_zero_turns_it_off(self):
        assert metrics.start_worker_server(0, "127.0.0.1") is None

    def test_defaults(self):
        fields = type(settings).model_fields
        assert fields["worker_metrics_port"].default == 8001
        assert fields["worker_metrics_host"].default == "127.0.0.1"

"""
app/config.py
─────────────
Centralised configuration via pydantic-settings.
All modules read settings from the singleton `settings` object — never from
os.environ directly and never with hardcoded values.
"""

from functools import lru_cache
from typing import Literal

from pydantic import Field
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    """Loads every required environment variable from the process environment
    or a .env file in the working directory."""

    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        case_sensitive=False,
        extra="ignore",
    )

    # ── PostgreSQL ────────────────────────────────────────────────────────────
    # Full async DSN for psycopg3.  Example:
    #   postgresql+psycopg://user:pass@localhost:5433/etl_db
    postgres_dsn: str

    # Optional DSN for the read-only `replica_pool` (CQRS read side).  Empty /
    # unset means "use the primary" — locally both pools point at the same
    # instance; in production this would be a streaming replica's DSN.
    replica_postgres_dsn: str | None = None

    # ── Redis ─────────────────────────────────────────────────────────────────
    # Host port 6380 = the driftengine Redis container (never 6379 — that
    # belongs to an unrelated project).  Inside compose this is overridden to
    # redis://redis:6379/0.
    redis_url: str = "redis://localhost:6380/0"

    # ── API ───────────────────────────────────────────────────────────────────
    # Host names the API answers to (the Host header, without the port); any other gets
    # 400.  "app" is its name inside compose, where Prometheus scrapes it.  "*" allows all.
    allowed_hosts: list[str] = ["localhost", "127.0.0.1", "app"]

    # ── LLM API Keys ─────────────────────────────────────────────────────────
    groq_api_key: str
    gemini_api_key: str

    # ── Inspector ─────────────────────────────────────────────────────────────
    stale_column_threshold: int = 100

    # ── LLM Token Limits ──────────────────────────────────────────────────────
    llm_max_input_tokens: int = 2048
    llm_max_output_tokens: int = 512
    # Longest wait for one provider's answer, its retries included.  Groq and then Gemini
    # must fit into INGEST_SYNC_TIMEOUT_S; the SDKs' own limit is up to 10 minutes.
    llm_timeout_s: float = Field(default=45.0, gt=0)
    # The same for one attempt of an embedding call (RETRY_MAX_ATTEMPTS attempts).
    embedding_timeout_s: float = Field(default=10.0, gt=0)

    # ── Self-Healing ──────────────────────────────────────────────────────────
    self_heal_max_retries: int = 3

    # ── Embeddings ────────────────────────────────────────────────────────────
    # Fixed at 768 — must match the vector(768) column definition in pgvector.
    # Do not change without migrating the index and all stored embeddings.
    embedding_dimension: int = 768

    # ── RAG Retrieval ─────────────────────────────────────────────────────────
    rag_top_k: int = 5

    # ── Semantic Graph ────────────────────────────────────────────────────────
    semantic_graph_confidence_threshold: float = 0.7

    # ── Resilience (Phase 4) ──────────────────────────────────────────────────
    # Circuit breaker (app/resilience/circuit_breaker.py), per provider:
    # this many consecutive failures within the window → OPEN; OPEN fails fast
    # for the cooldown, then lets one HALF_OPEN probe through.
    circuit_failure_threshold: int = 5
    circuit_window_s: int = 60
    circuit_cooldown_s: int = 30
    # Connectivity guard (app/resilience/connectivity_guard.py): total time
    # limit for acquiring a primary connection + SELECT 1.
    guard_timeout_s: float = 2.0
    # Retry decorator (app/resilience/retry.py): exponential backoff with full
    # jitter; max_attempts counts the first call.
    retry_base_delay_s: float = 0.2
    retry_max_delay_s: float = 2.0
    retry_max_attempts: int = 3

    # ── Gateway (Phase 2) ─────────────────────────────────────────────────────
    # Rate limiter (app/gateway/rate_limiter.py): two fixed windows per source_id.
    rate_limit_per_minute: int = 100
    rate_limit_burst: int = 20
    rate_limit_burst_window_s: int = 10
    # Request idempotency (app/gateway/idempotency.py).  The in-flight marker is
    # short-lived so a crashed request cannot block its key for long; a stored
    # result lives for req_ttl; the DDL-dedup cache lives for ddl_ttl.
    idempotency_req_ttl_s: int = 86400
    idempotency_inflight_ttl_s: int = 300
    idempotency_ddl_ttl_s: int = 3600
    # Backpressure (app/gateway/backpressure.py): queue depth above this → 503.
    max_queue_depth: int = 500
    # Number of worker streams (app/queue/streams.py) = asyncio workers in the worker
    # process.  Must be the same for the app and the worker; drain before changing it.
    worker_count: int = Field(default=4, ge=1)
    # Ingestion adapters (app/ingestion/source_router.py): JSON map of
    # source_id -> adapter name.  Sources not listed use "flat_json".
    # Example: SOURCE_ADAPTERS={"crm":"nested_json","iot":"key_value"}
    # Bodies (source_id optional in all three):
    #   flat_json    {"table":"orders","payload":{"amount":9.5}}
    #   nested_json  {"meta":{"table":"orders"},"data":{"amount":9.5}}
    #   key_value    {"table":"orders","fields":[{"key":"amount","value":"9.5","type":"float"}]}
    source_adapters: dict[str, Literal["flat_json", "nested_json", "key_value"]] = {}

    # ── Schema cache (Phase 5) ────────────────────────────────────────────────
    # TTL of schema_cache:{table} (app/cache/schema_cache.py).  Bounds how long
    # the semantic layer can see a stale schema.
    schema_cache_ttl_s: int = Field(default=30, ge=1)

    # ── Job queue and workers (Phase 3) ───────────────────────────────────────
    # TTL of job:{id}:* keys.  Must outlive idempotency_req_ttl_s.
    job_ttl_s: int = 172800
    # POST /ingest/sync gives up waiting after this long (the job keeps running).
    # Kept below the dashboard's 120 s HTTP timeout.
    ingest_sync_timeout_s: float = 110.0
    # DB_UNAVAILABLE: re-queue after this delay; CRASHED once this many attempts failed.
    job_requeue_delay_s: float = 30.0
    job_max_attempts: int = 3
    # Crash recovery: a pending entry idle this long is reclaimed, at most this many times.
    job_reclaim_idle_s: float = 60.0
    job_max_reclaims: int = 3
    # A running job refreshes its entry and the stream lease this often.  Keep it at
    # or below a quarter of job_reclaim_idle_s.
    worker_heartbeat_s: float = 15.0
    # On SIGTERM, running jobs get this long to finish before they are abandoned
    # (and reclaimed after the restart).
    worker_shutdown_grace_s: float = 30.0
    # Touched while every worker is alive; read by the container healthcheck.
    worker_alive_file: str = "/tmp/driftengine-worker.alive"

    # ── Observability (Phase 7) ───────────────────────────────────────────────
    # Spans go to stdout ("console") or are not created ("none").
    tracing_exporter: Literal["console", "none"] = "console"
    # The worker serves its metrics here (the API has GET /metrics).  0 = off.
    # Loopback only by default; compose sets 0.0.0.0 so Prometheus can reach it.
    worker_metrics_port: int = Field(default=8001, ge=0, le=65535)
    worker_metrics_host: str = "127.0.0.1"
    # Distinct source_id / table values a metric accepts before counting "other".
    metrics_max_label_values: int = Field(default=50, ge=1)

    @property
    def effective_replica_dsn(self) -> str:
        """DSN for the read pool: REPLICA_POSTGRES_DSN if set, else the primary."""
        return self.replica_postgres_dsn or self.postgres_dsn


@lru_cache(maxsize=1)
def get_settings() -> Settings:
    """Return the cached singleton Settings instance.

    Using lru_cache means the .env file is parsed exactly once per process
    lifetime, matching pydantic-settings best practice.
    """
    return Settings()


# Module-level convenience alias used throughout the codebase:
#   from app.config import settings
settings: Settings = get_settings()

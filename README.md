# DriftEngine — Autonomous Schema Drift & ETL Migration Engine

DriftEngine is an ingestion service for PostgreSQL that copes with schema drift. It takes JSON payloads over HTTP, compares each one with the live table, and then:

- creates a missing table, adds new columns, and widens a type where no value can be lost
- asks an LLM for nested values and for type conflicts; a type change runs only after a person approves it
- stores the row with an explicit INSERT, reads it back, and retries a failed INSERT with an LLM rewrite
- keeps every payload it cannot store in a dead-letter table

It is built from a LangGraph graph, a Redis Streams worker pool, pgvector for retrieving past events, a React dashboard and a command line.

---

## Project status: in progress

DriftEngine is unfinished. Do not point it at data you care about.

**What has been run**

- The test suite: 2,393 passed, 1 skipped (the skipped test needs an API on port 8000). It needs no LLM key.
- Live integration scenarios against a real API and worker process, with fake LLM providers: 16 of 16 passed.
- A stress test with real providers, which is **incomplete**: 30 of the plan's 52 requests were sent, 9 ended as the plan expects and 21 did not. Most of the mismatches come from the plan repeating UNIQUE values of its own seed data. Of the two LLM providers only Gemini answered, for two nested fields; no type conflict or self-healing call was made. [Results](docs/testing/stress-test-results.md).

**What has never been run** (with the current code)

- The `app` and `worker` Docker images, so `docker compose up --build` is untested
- Prometheus and Grafana: no PromQL query, alert rule or panel has been tried
- The dashboard in a browser against the real API (its type check and build pass)

**Known limitations**

- **No authentication.** Run it on localhost only, or behind an authenticating proxy.
- The app connects to PostgreSQL as a **superuser** (the user the compose file creates).
- Money columns are recognised **by name only** (`*_amount`, `*_price`, `*_cost`, `*_fee`). `plan_amount` becomes `NUMERIC(18,4)`; `amount_due` becomes `double precision`.
- The memory step makes **one embedding call for every payload key**, also without drift. In the stress test a payload without drift took about 7 s.
- A column with a **rejected** type change stays blocked: no new change is proposed for it, even after a newer approval.
- A type change that needs more than about **20 s** cannot be approved.
- The dashboard's Analysis page needs the `dashboard_db` database, which is **created by hand**.
- Only one worker process consumes a Redis instance at a time; `WORKER_COUNT` sets the number of workers inside it.
- Dead-lettered payloads are never replayed automatically.

---

## LLM API keys

You need your own API keys, and the providers' free-tier limits apply. In the stress test, Gemini's free tier allowed 20 requests per day for the model that generates DDL.

| Use | Provider and model | Key |
|---|---|---|
| DDL for nested values and type conflicts, self-healing | Groq `qwen/qwen3.8-27b`, then Gemini `gemini-3.5-flash` | `GROQ_API_KEY`, `GEMINI_API_KEY` (either is enough) |
| Embeddings (retrieval of past events) | Gemini `gemini-embedding-001` only | `GEMINI_API_KEY` |
| Dashboard Analysis page | Gemini `gemini-3.5-flash` only | `GEMINI_API_KEY` |

Without any key, scalar fields and safe widenings still work. What stops working:

- New nested objects and arrays, and type conflicts, go to the dead-letter queue (`LLM_UNAVAILABLE` or `LLM_CIRCUIT_OPEN`).
- A failed INSERT cannot be rewritten and ends in the dead-letter queue.
- Without `GEMINI_API_KEY` there is no retrieval: the LLM gets no past examples, memory records are written with an all-zero vector, and the Analysis page returns an error.

Both variables must be present. Leave one empty (`GROQ_API_KEY=`) to switch that provider off; do not leave the placeholder from `.env.example` in place.

**Data leaves your machine.** Table and column names, samples of payload values and database error messages are sent to these providers.

---

## Quick start

This is the path that has been run: PostgreSQL and Redis from Docker Compose, the API and the worker in a virtualenv on the host, the dashboard with npm. You need Docker with the Compose plugin, Python 3.12, and Node.js 18 or newer.

```bash
cp .env.example .env              # set GROQ_API_KEY and GEMINI_API_KEY, or leave them empty
docker compose up -d db redis     # PostgreSQL on 127.0.0.1:5433, Redis on 127.0.0.1:6380

python3.12 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
pip install -e . --no-deps        # the `driftengine` command
```

Then run each of these in its own terminal (activate the virtualenv in the first two):

```bash
uvicorn app.main:app --port 8000                  # API
python -m app.workers.worker_manager              # worker; without it jobs stay PENDING
cd dashboard && npm install && npm run dev        # dashboard on http://localhost:9999
```

Send a payload:

```bash
curl -s -X POST localhost:8000/ingest/sync -H 'Content-Type: application/json' \
  -d '{"table": "orders", "payload": {"order_id": 1001, "amount": 49.99}}'
```

The dashboard database (Analysis page only) and the test setup are in [setup](docs/setup/setup.md).

`docker compose up --build`, which also starts the API, the worker, Prometheus and Grafana in containers, is **UNTESTED** with the current code.

---

## Table of Contents

- [Project status](#project-status-in-progress)
- [LLM API keys](#llm-api-keys)
- [Quick start](#quick-start)
- [Key Capabilities](#key-capabilities)
- [System Architecture](#system-architecture)
- [Agent Roster](#agent-roster)
- [LangGraph Supervisor Graph](#langgraph-supervisor-graph)
- [GraphState](#graphstate)
- [Ingestion Layer](#ingestion-layer)
- [Gateway Layer](#gateway-layer)
- [Async Job Queue & Worker Pool](#async-job-queue--worker-pool)
- [Distributed DDL Serialization](#distributed-ddl-serialization)
- [Semantic Analysis — Three Layers](#semantic-analysis--three-layers)
- [RAG Memory Architecture](#rag-memory-architecture)
- [DDL & Migration Agent](#ddl--migration-agent)
- [Validation Layer](#validation-layer)
- [Execution & Query Transformer](#execution--query-transformer)
- [Self-Healing Fallback Loop](#self-healing-fallback-loop)
- [Memory Agent](#memory-agent)
- [Resilience Patterns](#resilience-patterns)
- [Caching Strategy](#caching-strategy)
- [Observability](#observability)
- [CQRS Read Layer](#cqrs-read-layer)
- [Schema Drift Decision Matrix](#schema-drift-decision-matrix)
- [LLM & Embedding Integration](#llm--embedding-integration)
- [Dead-Letter Queue](#dead-letter-queue)
- [Schema Version History](#schema-version-history)
- [Stale Column Flagging](#stale-column-flagging)
- [Database Tables Reference](#database-tables-reference)
- [Infrastructure](#infrastructure)
- [CAP Theorem Position](#cap-theorem-position)
- [Design Decisions](#design-decisions)
- [Verification Scenarios](#verification-scenarios)
- [Documentation](#documentation)
- [License](#license)

---

## Key Capabilities

| Capability | Description |
|---|---|
| **LangGraph Supervisor Graph** | Stateful graph of 8 agent nodes joined by conditional edges |
| **Three-Layer Semantic Analysis** | Naming convention inference → embedding-based RAG retrieval → cross-table relationship awareness |
| **pgvector RAG Memory** | Past drift events, schema snapshots, DLQ records, and validated DDL embedded and stored for future retrieval |
| **Schema Drift Detection** | Compares incoming JSON payload keys and inferred types against live `information_schema.columns` |
| **Rule-Based DDL Generation** | Generates `ALTER TABLE` statements for clean scalar drift without LLM involvement |
| **LLM-Assisted Reasoning** | Calls Groq / Gemini for nested/complex types, type conflicts, and self-healing — informed by RAG context |
| **Cross-Table Semantic Awareness** | Infers likely foreign keys across tables from `*_id` column names, recorded as suggestions |
| **JSONB Fallback** | Routes nested arrays and volatile objects to PostgreSQL JSONB columns |
| **Safe Type Widening** | Automatically promotes compatible types (e.g. INT → BIGINT, VARCHAR → TEXT), only when the column cannot hold the value |
| **Type Conflict Review** | A type change proposed by the LLM is recorded as `PENDING_REVIEW` and runs only when a person approves it; the payload goes to the dead-letter queue. A rejected change is not proposed again |
| **Mandatory Validation Layer** | Every DDL or SQL proposal passes syntax check, allowlist gate, and schema diff confirmation |
| **Explicit Column Mapping** | INSERT statements built with explicit column-to-value mapping — never `json_populate_record` |
| **Self-Healing Loop** | Captures tracebacks, queries RAG for similar past failures, rewrites SQL, retries up to 3× |
| **Dead-Letter Queue** | Failed records preserved with full error context |
| **At-Most-Once Storage** | A job's row, or its dead-letter row, is committed together with a marker for the job, so a worker that dies mid-job cannot store the payload twice |
| **Exact Values** | A number or text that cannot be stored exactly as sent is refused with 422 or dead-lettered, never rounded |
| **Schema Audit Trail** | Every DDL change logged with semantic notes, LLM flag, and RAG context used |
| **Stale Column Flagging** | Columns absent for N consecutive runs flagged for manual review — never auto-dropped |
| **Multi-Source Ingestion** | Source router dispatches different payload shapes through per-source adapters before graph entry |
| **Async Job Queue** | `POST /ingest` returns 202 + `job_id` immediately — no blocking on LLM calls |
| **Redis Streams Worker Pool** | N workers run full LangGraph graphs in parallel, with PEL crash recovery |
| **Distributed DDL Serialization** | Consistent hashing of `target_table` to a fixed worker preserves FCFS guarantee across processes |
| **Circuit Breakers** | CLOSED/OPEN/HALF_OPEN state machine per LLM provider; Redis-backed; fast-fail on provider failure |
| **Schema Cache** | Redis cache-aside on schema snapshots — semantic layer only; never used in INSERT construction |
| **CQRS Read Separation** | Graph nodes use `primary_pool`; the read and jobs APIs use `replica_pool` |
| **OpenTelemetry Tracing** | One span per LangGraph node; trace ID flows from HTTP request through queue into worker |
| **Prometheus + Grafana** | Metrics on ingestion rate, drift events, DLQ, LLM calls, circuit breaker state; the configuration has never been run |
| **Consistency over availability** | No graph execution against an unreachable primary; no concurrent DDL on the same table |
| **FCFS Concurrency Queue** | Per-table asyncio.Lock serializes concurrent migration operations within each worker |

---

## System Architecture

```
┌──────────────────────────────────────────────────────────────────────────────┐
│  INGESTION LAYER — Multiple Sources, Different Schemas                       │
│                                                                              │
│  Source A (flat JSON)    Source B (nested JSON)    Source C (key-value)     │
│         └─────────────────────────┴──────────────────────┘                  │
│                                   │                                          │
│                       ┌───────────▼────────────┐                            │
│                       │  Source Router         │                            │
│                       │  + Schema Normalizer   │                            │
│                       └───────────┬────────────┘                            │
└──────────────────────────────────────────────────────────────────────────────┘
                                    │
┌───────────────────────────────────▼──────────────────────────────────────────┐
│  GATEWAY LAYER                                                                │
│                                                                               │
│  Rate Limiter (fixed window) → Idempotency Check → Backpressure Guard       │
│                                                   202 Accepted + job_id     │
└───────────────────────────────────────────────────────────────────────────────┘
                                    │
┌───────────────────────────────────▼──────────────────────────────────────────┐
│  QUEUE LAYER (Redis Streams)                                                  │
│                                                                               │
│  Consumer Group: graph_workers                                                │
│  Worker 1 │ Worker 2 │ Worker 3 │ ... │ Worker N                            │
│  Table → Worker: consistent hash of target_table (DDL serialization)        │
└──────────────────────────────────────────────────────────────────────────────┘
                                    │
┌───────────────────────────────────▼──────────────────────────────────────────┐
│  GRAPH ENGINE (LangGraph Supervisor)                                          │
│                                                                               │
│  connectivity_guard → inspector → semantic → ddl →                           │
│  validation → execution → healing → memory                                   │
│                                                                               │
│  Each node emits OpenTelemetry spans                                         │
│  Circuit breakers wrap all external calls (Groq, Gemini)                    │
└──────────────────────────────────────────────────────────────────────────────┘
                                    │
┌───────────────────────────────────▼──────────────────────────────────────────┐
│  STORAGE LAYER                                                                │
│                                                                               │
│  ┌───────────────────────┐  ┌────────────────────┐  ┌─────────────────────┐ │
│  │ PostgreSQL PRIMARY    │  │ Read Pool (CQRS)   │  │ Redis               │ │
│  │                       │  │                    │  │                     │ │
│  │ - User data tables    │  │ Read-only pool on  │  │ - Schema cache      │ │
│  │ - schema_migration    │──│ primary, or a      │  │ - Job state         │ │
│  │   _log                │  │ replica if set)    │  │ - Idempotency keys  │ │
│  │ - dlq_failures        │  │                    │  │ - Rate limiter      │ │
│  │ - column_presence_log │  │ Read API           │  │ - Circuit state     │ │
│  │ - vector_drift_memory │  │ Audit queries      │  │ - Queue depth       │ │
│  │ - vector_semantic_    │  │ CQRS read model    │  │                     │ │
│  │   graph               │  │                    │  │                     │ │
│  │ - ingestion_jobs      │  │                    │  │                     │ │
│  └───────────────────────┘  └────────────────────┘  └─────────────────────┘ │
└──────────────────────────────────────────────────────────────────────────────┘
                                    │
┌───────────────────────────────────▼──────────────────────────────────────────┐
│  OBSERVABILITY LAYER                                                          │
│                                                                               │
│  OpenTelemetry spans, one JSON line each on stdout                           │
│  Prometheus metrics → Grafana                                                │
│  Text logs                                                                   │
└──────────────────────────────────────────────────────────────────────────────┘
```

---

## Agent Roster

| Agent | LangGraph Node | Responsibility |
|---|---|---|
| `ConnectivityGuardAgent` | `connectivity_guard` | Liveness check against primary before graph execution — routes `DB_UNAVAILABLE` directly to END |
| `InspectorAgent` | `inspector` | Queries live schema, produces DriftReport, updates column presence log |
| `SemanticAnalysisAgent` | `semantic` | Three-layer semantic enrichment, pgvector RAG retrieval, cross-table graph queries |
| `DDLAgent` | `ddl` | Rule-based and LLM-assisted DDL generation, consumes SemanticContext as input |
| `ValidationAgent` | `validation` | Three-stage gate: syntax → allowlist → schema diff confirmation |
| `ExecutionAgent` | `execution` | Transactional DDL execution, explicit INSERT construction and execution |
| `HealingAgent` | `healing` | RAG-informed self-healing retry loop, DLQ routing on exhaustion |
| `MemoryAgent` | `memory` | Writes all outcomes to pgvector — always the final node before terminal state |

The supervisor is not a node of its own: it is the set of routing functions on the graph's edges. The worker builds the initial state.

---

## LangGraph Supervisor Graph

Defined in `app/graph/supervisor.py` as a `StateGraph(GraphState)`.

**Node registration order:**
```
connectivity_guard → inspector → semantic → ddl → validation → execution → healing → memory
```

**Conditional edges:**

| After node | Condition | Next node |
|---|---|---|
| `connectivity_guard` | `db_reachable: False` | END (`DB_UNAVAILABLE`) |
| `connectivity_guard` | `db_reachable: True` | `inspector` |
| `inspector` | All drift items `NO_DRIFT` | `execution` (direct INSERT) |
| `inspector` | Any `NEW_SCALAR` or `TYPE_WIDENING` only | `ddl` (skip semantic) |
| `inspector` | Any `NEW_NESTED` or `TYPE_CONFLICT` | `semantic` → `ddl` |
| `validation` | `passed: False`, reason `ALLOWLIST` | `memory` → END |
| `validation` | `passed: False`, reason `SYNTAX` or `SCHEMA_DIFF` | `memory` → END |
| `validation` | `passed: True` | `execution` |
| `execution` | Success | `memory` → END |
| `execution` | `InsertExecutionError` | `healing` |
| `healing` | Retry succeeded | `memory` → END |
| `healing` | `heal_attempts == max_retries` | `memory` → END (DLQ) |
| `healing` | Validation rejected rewrite | increment attempts, retry `healing` |

**Fixed edges:** `semantic → ddl`, `ddl → validation`, `memory → END`

---

## GraphState

Defined in `app/graph/state.py` as a LangGraph `TypedDict`.

```python
from typing import Literal, TypedDict

TerminalStatus = Literal["SUCCESS", "DLQ", "PENDING_REVIEW", "DB_UNAVAILABLE"]

class GraphState(TypedDict):
    # Input
    payload: dict
    target_table: str
    source_id: str              # identifies the ingestion source (X-Source-ID header)
    job_id: str                 # UUID assigned at enqueue time; flows through graph for tracing

    # Connectivity guard output
    db_reachable: bool          # set by connectivity_guard_node before inspector runs

    # Inspector output
    drift_report: DriftReport | None

    # Semantic output
    semantic_context: SemanticContext | None

    # DDL output
    ddl_proposal: DDLProposal | None

    # Validation output
    validation_result: ValidationResult | None

    # Execution output
    insert_statement: InsertStatement | None
    execution_error: InsertExecutionError | None

    # Healing
    heal_attempts: int
    last_heal_sql: str | None

    # Memory
    memory_written: bool

    # Terminal
    terminal_status: TerminalStatus | None
    terminal_reason: str | None
```

Every agent node receives the full `GraphState`, reads only its own input fields, writes only its own output fields, and returns the updated state. No agent writes to another agent's output fields.

---

## Ingestion Layer

**Files:** `app/ingestion/source_router.py`, `app/ingestion/schema_normalizer.py`, `app/ingestion/adapters/`

Different source systems send different payload shapes. The ingestion layer normalizes them before gateway entry.

**Flow:**
```
POST /ingest
  → read X-Source-ID header
  → source_router selects adapter
  → adapter.normalize(raw_body) → NormalizedPayload
  → schema_normalizer.validate(NormalizedPayload)
  → pass to gateway layer → 202 Accepted + job_id
```

**Adapters:**

| File | Status | Description |
|---|---|---|
| `base_adapter.py` | Abstract interface | `normalize(raw_body: bytes) -> NormalizedPayload` |
| `flat_json_adapter.py` | Fully implemented | Pass-through; extracts `target_table` from body |
| `nested_json_adapter.py` | Fully implemented | `{"meta": {"table": "orders"}, "data": {...}}` |
| `key_value_adapter.py` | Fully implemented | `{"table": "orders", "fields": [{"key", "value", "type"}]}`; `type` is optional and converts only when exact |

`SOURCE_ADAPTERS`, a JSON map such as `{"crm": "nested_json"}`, assigns an adapter to a `source_id`; every other source uses `flat_json`. `flat_json` ignores top-level keys other than `table`, `payload` and `source_id`. The CLI sends `flat_json` only, and refuses a file with such extra keys.

`schema_normalizer.py` validates that every normalized payload contains `target_table: str` and `payload: dict`. Payloads missing either field are rejected before queue entry. The table name and the top-level payload keys must match `[A-Za-z_][A-Za-z0-9_]{0,62}` and are lower-cased (`userName` → column `username`); any other key, two keys that differ only in case, and system tables get 422. So do the keys `id` and `ingested_at`, which DriftEngine fills itself, and a table name or key that is a PostgreSQL reserved word (`order`, `user`, `left`, ...; the list is PostgreSQL's own two reserved categories). Nested keys are stored as sent. A key that appears twice in one JSON object, at any depth, gets 422. So does a value that cannot be stored as sent, at any depth and in all three formats: a JSON number that a 64-bit float would round or that is out of range (`12345678901234567.89`, `1e400`), `NaN`, a NUL character, a lone surrogate. Send such a number as a string to keep every digit. The request must be `Content-Type: application/json` (415 otherwise).

---

## Gateway Layer

**Files:** `app/gateway/idempotency.py`, `app/gateway/rate_limiter.py`, `app/gateway/backpressure.py`

### Access

There is no authentication. The API answers only to the host names in `ALLOWED_HOSTS` (default `localhost`, `127.0.0.1` and `app`; 400 otherwise), and docker compose publishes every port on 127.0.0.1 only. Keep it that way, or put an authenticating proxy in front.

### Idempotency

Two distinct mechanisms — not conflated:

**DDL deduplication (server-side, automatic):**
- Key: `SHA-256(source_id + target_table + drift_fingerprint)`
- `drift_fingerprint` = `sorted([(col, drift_type, inferred_type) for each DriftItem])` — computed from detected drift items, not raw payload
- If the same schema drift has already been applied within 1 hour: skip DDL generation, return cached `DDLProposal`
- Row insertion is never deduplicated — `{order_id: 1, amount: 99.99}` arriving twice is two legitimate records

**Request retry deduplication (client-supplied):**
- Client sends `X-Idempotency-Key: <uuid>` header on original request and retries
- The key is stored with the `job_id` (TTL: 24 hours), atomically with the job
- On key hit: same job, with `Idempotent-Replayed: true`. `/ingest` answers 202 + `job_id`, `/ingest/sync` the job's result
- If header absent: non-idempotent request, no dedup

### Rate Limiting

Fixed windows per `source_id`. Default: 100 req/min, burst 20 req/10s. Returns `429 Too Many Requests` with `Retry-After` header on limit breach.

### Backpressure Guard

If `queue_depth > MAX_QUEUE_DEPTH` (default 500): returns `503 Service Unavailable` with `Retry-After: 30`. The depth is derived from the streams (`lag + pending`), plus jobs waiting for a `DB_UNAVAILABLE` retry; there is no counter to drift.

---

## Async Job Queue & Worker Pool

**Files:** `app/workers/graph_worker.py`, `app/workers/worker_manager.py`

### Why Redis Streams

- **Consumer groups** — multiple workers claim jobs without duplication
- **Acknowledgement** — job not removed until worker ACKs completion
- **Pending entries list (PEL)** — a crashed worker's job is reclaimed from the same stream after 60s

### Job Lifecycle

```
PENDING  → enqueued in Redis Stream; idempotency key written
RUNNING  → worker claims via XREADGROUP; sets job:{id}:status = RUNNING
SUCCESS  → graph completes; worker writes result; ACKs stream entry
FAILED   → terminal_status DLQ; worker writes result; ACKs
PENDING  → DB_UNAVAILABLE: retried after 30s, at most 3 attempts
CRASHED  → 3 DB_UNAVAILABLE attempts, a 4th worker death on the same job, or an unhandled graph error
```

**A payload is stored at most once per job.** The row, or the dead-letter row, is committed in one transaction with a marker in `ingestion_job_writes` (`app/db/job_writes.py`). A job that is run again after a crash finds the marker and is finished from it instead of being stored a second time. Its result then has no `trace_*` sections, and its reason ends in "(recorded by a run that was interrupted before it could report)".

### Job Endpoints

| Method | Path | Description |
|---|---|---|
| `POST /ingest` | — | Accept payload; return `{job_id, status: "PENDING"}` (202) |
| `POST /ingest/sync` | — | Same queue, but waits and returns the full result (200); 504 + `job_id` on timeout |
| `GET /jobs/{job_id}` | — | Poll job status, `current_node` and result |
| `GET /jobs/{job_id}/result` | — | Full result once terminal |
| `GET /jobs` | — | Jobs, newest first: `?status=&target_table=&limit=&offset=` → `{jobs, total, limit, offset}`. `result` is `null` here: fetch it per job |
| `GET /queue/depth` | — | Queued + running jobs, per worker |

### Worker Pool

`graph_worker.py` — each worker runs as an independent asyncio task, claims one job at a time from its own stream, runs the graph with `compiled.astream()` (publishing `current_node`), writes result to Redis and `ingestion_jobs` table, ACKs on completion.

`worker_manager.py` — spawns `WORKER_COUNT` workers on startup (default 4) and restarts any that dies; the restarted worker then reclaims its own pending entries, so table ownership is preserved. Runs in its own process: `python -m app.workers.worker_manager`.

---

## Distributed DDL Serialization

The existing `asyncio.Lock` FCFS queue in `app/queue/fcfs.py` is process-local. Multiple workers independently claiming jobs for the same table each hold a local lock that is meaningless to the others — reintroducing the exact DDL race condition the FCFS queue was designed to prevent.

**Concrete failure scenario without serialization:**
1. Worker A claims job for `orders` — finds `amount` is `NEW_SCALAR`
2. Worker B claims job for `orders` simultaneously — also finds `amount` is `NEW_SCALAR`
3. Both generate `ALTER TABLE orders ADD COLUMN amount DOUBLE PRECISION`
4. Worker A executes — succeeds
5. Worker B executes — `ERROR: column "amount" already exists` → DLQ

**Solution — consistent hashing of `target_table` to a fixed worker:**

```python
def assign_worker(target_table: str, worker_count: int) -> int:
    return int(hashlib.md5(target_table.encode()).hexdigest(), 16) % worker_count
```

All jobs for the same `target_table` always route to the same worker. Within that worker the existing `asyncio.Lock` FCFS queue operates exactly as before. `app/queue/fcfs.py` is unchanged.

**Why not Redis SETNX distributed lock:** No TTL management (no risk of a slow LLM call expiring a lock mid-DDL), no heartbeat task, no crash recovery for the lock itself. Static table ownership is simpler and correct.

**Acknowledged tradeoff:** A hot table bottlenecks its assigned worker. Acceptable — DDL events are rare. Upgrade path: shard by `(target_table, payload_hash)` range (not implemented).

---

## Semantic Analysis — Three Layers

**Files:** `app/semantic/naming_conventions.py`, `app/semantic/embeddings.py`, `app/semantic/vector_store.py`, `app/semantic/rag_retriever.py`, `app/semantic/semantic_graph.py`

**LangGraph node:** `SemanticAnalysisAgent` in `app/graph/nodes/semantic_node.py`

**Invoked when:** DriftReport contains `NEW_NESTED` or `TYPE_CONFLICT` items. For other drift the DDL node applies the Layer 1 name rules itself.

### Layer 1 — Naming Convention Inference

Pure pattern matching on column names — no I/O, no async.

| Name Pattern | Semantic Inference | PostgreSQL Type Override |
|---|---|---|
| `*_at`, `*_time`, `*_timestamp`, `*_date` | Temporal field | `TIMESTAMPTZ` |
| `*_id`, `id_*` | Identifier / FK candidate | `BIGINT` (`TEXT` for a string) |
| `is_*`, `has_*`, `can_*`, `was_*` | Boolean flag | `BOOLEAN` |
| `*_count`, `*_total`, `*_qty`, `*_quantity` | Numeric aggregate | `BIGINT` |
| `*_amount`, `*_price`, `*_cost`, `*_fee` | Monetary value | `NUMERIC(18,4)` |
| `*_url`, `*_uri`, `*_link`, `*_href` | URL string | `TEXT` |
| `*_json`, `*_data`, `*_payload`, `*_meta` | Unstructured blob | `JSONB` |
| `*_code`, `*_key`, `*_token`, `*_hash` | Fixed-format string | `TEXT` |
| `*_log`, `*_events`, `*_history`, `*_updates` | Event series | `JSONB` |
| `*_email`, `*_phone`, `*_address` | Contact field | `TEXT` |

A name only suggests a type. The override applies only if a column of that type keeps the actual value exactly; otherwise the column gets the type of the value (`line_total: 49.99` → `DOUBLE PRECISION`, `created_at: "now"` → `TEXT`). `BIGINT` and `NUMERIC(18,4)` take JSON numbers only (`NUMERIC(18,4)` at most 4 decimals), `BOOLEAN` only `true`/`false`, `JSONB` only objects and arrays, `TIMESTAMPTZ` only ISO 8601 dates and timestamps to the microsecond. Overrides recorded in `SemanticContext.layer1_overrides`.

### Layer 2 — Embedding-Based RAG Retrieval

Embeds current drift context, queries `vector_drift_memory` via pgvector cosine similarity. Top-5 retrieved records assembled into `SemanticContext.rag_examples`, injected into DDL Agent LLM prompts as few-shot examples.

**What gets embedded:**

| Unit | Embedded Text | Metadata |
|---|---|---|
| Past drift event | `"{table}.{col}: {inferred_type} → {ddl_applied}"` | table, col, drift_type, outcome, timestamp |
| Schema snapshot | Concatenated `"{col}: {pg_type}"` for all columns | table_name, snapshot_at |
| DLQ record | `"{table}.{col}: error: {pg_error_message}"` | table, failure_reason, retry_count |
| Validated DDL | `"{ddl_statement}"` | drift_type, llm_generated, validation_outcome |

**Retrieval:** Embedding model: Gemini `gemini-embedding-001` (768 dimensions). There is no fallback: without it the job runs with an empty RAG context, and memory records are written with an all-zero vector. Top-K: 5. Similarity: cosine distance via pgvector `<=>` operator.

### Layer 3 — Cross-Table Semantic Graph

Queries `vector_semantic_graph` for inferred relationships between the current table and other known tables:

- **FK pattern:** `orders.customer_id` + a table `customer` or `customers` with an `id` column → `INFERRED_FK` (confidence 0.75)

This is the only relationship produced today: `NAMING_PATTERN` and `SHARED_PREFIX` are defined, but nothing creates them.

Relationships stored with confidence (0.0–1.0). Surfaced in `schema_migration_log.semantic_note`. **Never auto-enforced** — human review required before any FK constraint is added.

**Output — `SemanticContext`:**
```python
SemanticContext(
    layer1_overrides: dict[str, str],
    rag_examples: list[RAGExample],
    semantic_graph_hints: list[GraphHint],
    embedding_model_used: str
)
```

---

## RAG Memory Architecture

All vector memory lives in PostgreSQL via the `pgvector` extension.

### `vector_drift_memory`

| Column | Type | Description |
|---|---|---|
| `id` | BIGSERIAL | Primary key |
| `embedding` | `vector(768)` | Gemini embedding |
| `content` | TEXT | The text that was embedded |
| `record_type` | TEXT | `DRIFT_EVENT`, `SCHEMA_SNAPSHOT`, `DLQ_RECORD`, `VALIDATED_DDL` |
| `metadata` | JSONB | table, column, drift_type, outcome, timestamp, etc. |
| `created_at` | TIMESTAMPTZ | Write timestamp |

**Index:** `CREATE INDEX ON vector_drift_memory USING ivfflat (embedding vector_cosine_ops) WITH (lists = 100)`

### `vector_semantic_graph`

| Column | Type | Description |
|---|---|---|
| `id` | BIGSERIAL | Primary key |
| `source_table` | TEXT | Table containing the source column |
| `source_column` | TEXT | Column being analyzed |
| `related_table` | TEXT | Inferred related table |
| `related_column` | TEXT | Inferred related column |
| `relationship_type` | TEXT | `INFERRED_FK`, `NAMING_PATTERN`, `SHARED_PREFIX` |
| `confidence` | DOUBLE PRECISION | 0.0–1.0 |
| `embedding` | `vector(768)` | Embedding of the relationship description |
| `created_at` | TIMESTAMPTZ | Write timestamp |

---

## DDL & Migration Agent

**Files:** `app/agent/rule_engine.py`, `app/agent/llm_agent.py`, `app/agent/prompts.py`

**LangGraph node:** `DDLAgent` in `app/graph/nodes/ddl_node.py`

### Rule-Based Path (no LLM)

| Condition | DDL |
|---|---|
| `NEW_SCALAR`, inferred `TEXT` | `ALTER TABLE t ADD COLUMN col TEXT` |
| `NEW_SCALAR`, inferred `BIGINT` | `ALTER TABLE t ADD COLUMN col BIGINT` |
| `NEW_SCALAR`, inferred `DOUBLE PRECISION` | `ALTER TABLE t ADD COLUMN col DOUBLE PRECISION` |
| `NEW_SCALAR`, inferred `BOOLEAN` | `ALTER TABLE t ADD COLUMN col BOOLEAN` |
| `NEW_SCALAR`, Layer 1 override → `TIMESTAMPTZ` | `ALTER TABLE t ADD COLUMN col TIMESTAMPTZ` |
| `NEW_SCALAR`, Layer 1 override → `NUMERIC(18,4)` | `ALTER TABLE t ADD COLUMN col NUMERIC(18,4)` |
| `NEW_SCALAR`, Layer 1 override → `BIGINT` | `ALTER TABLE t ADD COLUMN col BIGINT` |
| `TYPE_WIDENING` | `ALTER TABLE t ALTER COLUMN col TYPE {new_type}` |

### LLM Path (Groq / Gemini) — with RAG context injected

- `NEW_NESTED`: LLM receives `SemanticContext.rag_examples` as few-shot examples
- `TYPE_CONFLICT`: LLM receives conflict details + RAG examples of similar past conflicts
- LLM output is raw text — not executed until Validation Layer clears it
- `requires_human_review: True` for all `TYPE_CONFLICT` proposals: a job never executes these, even when valid

An `ALTER COLUMN ... TYPE` runs only if it keeps every value the column can hold (to `TEXT`, `INT` → `BIGINT`, `REAL` → `DOUBLE PRECISION`, a longer `VARCHAR`, ...), and `USING` may only cast the column straight to the new type. Any other type change fails validation: it is neither run nor logged, and the payload is dead-lettered.

### Type Conflicts — proposed, executed only on approval

A `TYPE_CONFLICT` is a value that the existing column cannot hold exactly and that no safe widening makes room for (see [What counts as drift](#what-counts-as-drift-on-an-existing-column)).

1. The LLM proposes one lossless `ALTER COLUMN ... TYPE` per conflicting column, usually to `TEXT`. There are no shadow columns: nothing would write the value into a second column, so validation refuses `ADD COLUMN` for a conflict.
2. A proposal that passes validation is written to `schema_migration_log` with `status: PENDING_REVIEW`. It is not executed, cached or remembered as validated DDL.
3. The payload goes to the dead-letter queue with `failure_reason: TYPE_CONFLICT`, and the job ends in `DLQ`. Nothing else in that payload is executed either, such as an `ADD COLUMN` for a new key.
4. While a proposal for the same table and column is `PENDING_REVIEW`, further conflicts on that column go straight to the dead-letter queue without an LLM call.
5. Once a proposal is rejected, the column gets no new one: further conflicts on it are dead-lettered without an LLM call, and the `terminal_reason` says that the change was rejected.
6. A proposal that fails validation (syntax, allowlist or schema diff) is neither run nor recorded. The payload is still dead-lettered as `TYPE_CONFLICT` and the job ends in `DLQ`; `terminal_reason` carries the validation reason. With nothing recorded, the next conflict on the column asks the LLM again.

A review (`PATCH /dashboard/migration/{id}/review`, or `driftengine migrations approve|reject <id>`) needs a `PENDING_REVIEW` row, otherwise the answer is 409.

- **Reject** (`ROLLED_BACK`) works for every pending row and runs nothing.
- **Approve** (`APPLIED`) runs the type change, in one transaction with the log row, and returns `executed: true`. The proposal is checked against the live schema first: the table and column must still exist, no stored value may be lost, and the new type must hold the value that caused it. Otherwise the answer is 409 and the row stays pending. 503 means that the table was in use for too long, the change took longer than 20 s, or the database did not answer.
- Approving does not replay dead-lettered payloads: send them again, then mark the entries resolved.
- For a row written by an older version, whose DDL had already run, approving only changes the log row.

`GET /dashboard/review/pending` marks each pending migration with `approvable`; `false` means that it can only be rejected.

---

## Validation Layer

**Files:** `app/validation/syntax.py`, `app/validation/allowlist.py`, `app/validation/schema_diff.py`

**LangGraph node:** `ValidationAgent` in `app/graph/nodes/validation_node.py`

Three-stage gate — short-circuit on first failure:

1. **Syntax** — pglast AST parse. Reject malformed SQL and more than one statement.
2. **Allowlist** — AST-based. Permit only `ALTER TABLE ADD COLUMN`, `ALTER TABLE ALTER COLUMN TYPE`, `INSERT INTO`. Reject everything else unconditionally — including DROP, TRUNCATE, DELETE, UPDATE, CREATE, GRANT, REVOKE, COPY, SET, DO. A statement must target the proposal's table and column with a single subcommand, and may not contain subqueries or function calls outside a short list.
3. **Schema Diff** — Re-query `information_schema` live. Confirm proposed change is consistent with current schema state.

Schema diff is skipped for INSERT rewrites from HealingAgent (syntax + allowlist only).

On failure: the node returns a failed `ValidationResult` with `terminal_status` and `terminal_reason`, and routes to memory → END; nothing is executed. The job ends in `DLQ` with one dead-letter row: `failure_reason` is `TYPE_CONFLICT` for the proposal of a type conflict, otherwise `VALIDATION_REJECTED`.

---

## Execution & Query Transformer

**Files:** `app/execution/ddl_runner.py`, `app/execution/insert_builder.py`, `app/execution/query_runner.py`

**LangGraph node:** `ExecutionAgent` in `app/graph/nodes/execution_node.py`

### DDL Execution

- Wrapped in `BEGIN; ... COMMIT;` with `ROLLBACK` on exception
- On success: writes to `schema_migration_log` including `semantic_note` from `SemanticContext.semantic_graph_hints`

### INSERT Construction (explicit column mapping)

- Re-queries `information_schema.columns` after DDL commit — **never uses cache**
- Orders by `ordinal_position`
- Excludes `id`, `ingested_at`
- Binds `None` for schema columns absent from payload
- Returns `InsertStatement(sql, bound_values)` as matched pair

### INSERT Execution

- Parameterized only — never string-interpolated values
- On exception: raises `InsertExecutionError` with full traceback and PostgreSQL error code

---

## Self-Healing Fallback Loop

**File:** `app/healing/loop.py`

**LangGraph node:** `HealingAgent` in `app/graph/nodes/healing_node.py`

**Loop:**
1. Query `vector_drift_memory` for similar past `DLQ_RECORD` entries (cosine similarity on error message embedding)
2. Inject retrieved examples into `PROMPT_SELF_HEAL` as additional context
3. LLM rewrites INSERT
4. Pass through ValidationAgent (syntax + allowlist only — schema diff skipped)
5. Execute via QueryRunner, then read the row back: unless every non-null payload value is in the column of its own key, roll it back and count a failed attempt. A rewrite may cast a value, but not rename, omit, replace or narrow a column
6. On success: update GraphState, hand to MemoryAgent
7. On failure: increment `heal_attempts`, loop
8. On exhaustion (`heal_attempts == max_retries`): route to DLQ, hand to MemoryAgent

**The first INSERT is read back the same way.** If a column did not keep a value exactly (`"1.2345678"` into `NUMERIC(18,4)`), the row is rolled back and the payload goes to the DLQ as `VALUE_NOT_KEPT` without an LLM call: rewriting the INSERT cannot change a column type.

**DLQ bypass conditions (no retry):**
- `ValidationResult.failure_stage == "ALLOWLIST"`
- `VALUE_NOT_KEPT` from the first INSERT
- PostgreSQL error code `23505` (unique violation)
- PostgreSQL error code `23503` (foreign key violation)

---

## Memory Agent

**File:** `app/graph/nodes/memory_node.py`

Always the last node before END. Writes all ingestion outcomes to pgvector.

**Writes on SUCCESS:**
- `DRIFT_EVENT` record per resolved drift item
- `SCHEMA_SNAPSHOT` record — full current schema of the target table
- `VALIDATED_DDL` record — the DDL statement that passed validation

**Writes on DLQ:**
- `DLQ_RECORD` record with error message and failure reason
- `DRIFT_EVENT` record with outcome `DLQ`

The code still accepts `terminal_status: PENDING_REVIEW`, but no node sets it any more: `PENDING_REVIEW` is the status of a proposal in `schema_migration_log`, not the end of a job.

**On DB_UNAVAILABLE:**
- Skips all pgvector writes — primary was unreachable; writing is unsafe
- Logs partition event with `job_id` and `target_table`
- Sets `memory_written: False`
- Does not raise

**Cross-table graph hints** written to `vector_semantic_graph` when `SemanticContext.semantic_graph_hints` is non-empty and confidence > 0.7. Deduplication check runs before write — skips if existing entry has equal or higher confidence.

Write failures are caught and logged — never raised (best-effort).

---

## Resilience Patterns

**Files:** `app/resilience/circuit_breaker.py`, `app/resilience/connectivity_guard.py`, `app/resilience/retry.py`

### Circuit Breaker — LLM Providers

State machine per provider (`groq`, `gemini_llm`, `gemini_embedding`). State stored in Redis.

```
CLOSED (normal)
  → 5 consecutive failures within 60s → OPEN

OPEN (fast-fail)
  → all calls return CircuitOpenError immediately
  → 30s cooldown → HALF_OPEN

HALF_OPEN (probe)
  → allow 1 call through
  → on success → CLOSED
  → on failure → OPEN
```

| Redis Key | Purpose | TTL |
|---|---|---|
| `circuit:{provider}:state` | `CLOSED` / `OPEN` / `HALF_OPEN` | No TTL (managed) |
| `circuit:{provider}:failure_count` | Consecutive failure counter | 60s window |

**A provider that does not answer** is given up after `LLM_TIMEOUT_S` (45 s, retries included), and an embedding attempt after `EMBEDDING_TIMEOUT_S` (10 s). Both count as failures, so a hanging provider opens its breaker too. While one job waits, its worker runs no other job.

**When circuit OPEN:**
- LLM path: DDL node routes `NEW_NESTED`/`TYPE_CONFLICT` directly to DLQ with `terminal_reason: LLM_CIRCUIT_OPEN`
- Embedding path: SemanticAgent returns empty RAG context; `embedding_model_used: "circuit_open"`

### Connectivity Guard

`app/resilience/connectivity_guard.py` — `SELECT 1` against primary with 2s timeout before graph entry.

- On success: sets `db_reachable = True`, graph continues to `inspector`
- On failure: sets `terminal_status = "DB_UNAVAILABLE"`, job status → `PENDING`, re-queued after 30s, partition event logged

**What this guarantees:** No graph execution against an unreachable primary.

**What this does not guarantee:** It is a TCP liveness probe — not a schema consistency guarantee. DDL consistency under concurrency is enforced by consistent hashing serialization, not this node.

### Retry with Exponential Backoff

`app/resilience/retry.py` — decorator with configurable base delay, max retries, jitter.

Applied to: DB pool acquisition, Redis commands, embedding API calls.
Not applied to: LLM DDL generation (circuit breaker handles that).

---

## Caching Strategy

**File:** `app/cache/schema_cache.py`

### Schema Snapshot Cache

| Key | Value | TTL |
|---|---|---|
| `schema_cache:{table_name}` | JSON `{column_name: pg_type}` | 30 seconds |

**Write:** `inspector_node.py` after querying `information_schema`.

**Read:** `semantic_node.py` only — for cross-table relationship hints before DDL execution.

**Invalidate:** `execution_node.py` after every successful DDL commit.

**Critical scope contract:** The schema cache is **never used in `insert_builder.py`** or anywhere in INSERT construction. `insert_builder.py` always re-queries `information_schema.columns` live after DDL commit. A cache miss is always safe — falls back to primary read.

### What Is Not Cached

- `vector_drift_memory` queries — cosine similarity results are context-dependent
- `dlq_ingestion_failures` — always fresh reads needed
- `ingestion_jobs` status — Redis is already the hot store

---

## Observability

**Files:** `app/observability/tracing.py`, `app/observability/metrics.py`

### OpenTelemetry Distributed Tracing

- One trace per webhook request — trace ID propagated through queue into worker
- One span per LangGraph node — span name: `agent.{node_name}`
- Local export: `ConsoleSpanExporter` (structured JSON to stdout)
- Production: swap to `OTLPSpanExporter` — one line change in `tracing.py`

**Span attributes per node:**

| Node | Attributes |
|---|---|
| `connectivity_guard` | `db.reachable`, `db.latency_ms` |
| `inspector` | `table.name`, `drift.types`, `drift.item_count`, `cache.hit` |
| `semantic` | `layer1.overrides_count`, `rag.examples_retrieved`, `embedding.model` |
| `ddl` | `ddl.rule_based`, `ddl.llm_used`, `ddl.proposal_count` |
| `validation` | `validation.passed`, `validation.failure_stage` |
| `execution` | `execution.ddl_ok`, `execution.insert_ok` |
| `healing` | `healing.attempts`, `healing.terminal` |
| `memory` | `memory.records_written`, `memory.pgvector_ok` |

### Prometheus Metrics

The API exposes its metrics at `GET /metrics` (port 8000), the worker process its own at `WORKER_METRICS_PORT` (8001).

| Metric | Type | Labels |
|---|---|---|
| `ingestion_requests_total` | Counter | `source_id`, `status` |
| `ingestion_latency_seconds` | Histogram | `source_id`, `terminal_status` |
| `drift_events_total` | Counter | `table`, `drift_type` |
| `dlq_entries_total` | Counter | `table`, `failure_reason` |
| `llm_calls_total` | Counter | `provider`, `call_type`, `outcome` |
| `llm_call_duration_seconds` | Histogram | `provider`, `call_type` |
| `circuit_breaker_state` | Gauge | `provider` (0=CLOSED, 1=OPEN, 2=HALF_OPEN) |
| `queue_depth` | Gauge | — |
| `worker_active_count` | Gauge | — |
| `healing_attempts_total` | Counter | `table`, `outcome` |
| `dlq_write_failures_total` | Counter | `table`, `failure_reason` |
| `cache_hits_total` / `cache_misses_total` | Counter | `cache_key_type` |
| `replica_lag_seconds` | Gauge | — |

### Alert Rule

`infra/prometheus/alerts.yml` holds one rule, `DeadLetterWriteFailed`: a payload could be stored neither in its table nor in the dead-letter queue, so it is lost unless the source sends it again. It fires until the worker restarts. No Alertmanager is configured: the alert shows only in the Prometheus UI.

Neither Prometheus nor Grafana has ever been run for this project. Tests check the configuration files, the rule and the dashboard JSON as far as they can without them; no PromQL expression has been executed.

### Grafana Dashboard

One dashboard with three rows (`infra/grafana/provisioning/dashboards/json/driftengine.json`).

**Row 1 — Ingestion Pipeline Health:** Request rate by source, queue depth over time, worker utilization, P50/P95/P99 ingestion latency.

**Row 2 — Schema Drift Activity:** Drift type breakdown, tables with most drift activity, DLQ rate over time, healing success rate.

**Row 3 — Resilience State:** Circuit breaker state per provider, LLM call duration P95, rate limit rejections by source, connectivity guard partition events, dead-letter writes that failed.

---

## CQRS Read Layer

**File:** `app/routers/read_api.py`, `app/routers/jobs_api.py`

All graph nodes use `primary_pool`. The read API and the jobs API use `replica_pool`; the `/dashboard/*` endpoints use the primary.

`replica_pool` is configured with `default_transaction_read_only=on` — any write attempted through it is rejected at the connection level.

In production, `replica_pool` DSN points at a PostgreSQL streaming replica (commented-out `db_replica` service in `docker-compose.yml` shows full config). Zero application code changes needed to activate.

All read responses, errors included, carry `X-Data-Source: replica` and `X-Replica-Lag-Ms` (0 when the read pool is the primary, -1 if the lag could not be measured). A read database that does not answer gives 503. List endpoints take `limit` (1-200, default 50) and `offset`, and return `total`.

| Endpoint | Pool | Description |
|---|---|---|
| `GET /schema/{table}/history` | replica | Migration history for a table |
| `GET /schema/{table}/columns` | replica | Current column definitions |
| `GET /dlq` | replica | All DLQ entries |
| `GET /dlq/{id}` | replica | Single DLQ entry |
| `GET /jobs` | replica | Jobs, newest first, filtered by `status` and `target_table` |
| `GET /jobs/{job_id}` | Redis first, replica fallback | Job status and result |
| `GET /metrics/drift-summary` | replica | Drift event summary |
| `GET /metrics` | — | Prometheus scrape endpoint |

---

## Schema Drift Decision Matrix

| Scenario | Semantic Layer? | LLM? | Action |
|---|---|---|---|
| New key, scalar — no name pattern match | No | No | Rule-based DDL |
| New key, scalar — Layer 1 pattern match | Layer 1 only | No | Rule-based DDL with type override |
| New key, nested object/array | All 3 layers | Yes (RAG-informed) | `ADD COLUMN JSONB` |
| Existing column that holds the value | No | No | None — direct INSERT |
| Existing column, safe widening | No | No | `ALTER COLUMN TYPE` |
| Existing column, type conflict | All 3 layers | Yes (RAG-informed) | Record proposal as `PENDING_REVIEW` (not executed) → DLQ |
| Same conflict, proposal already pending | All 3 layers | No | DLQ |
| Same conflict, proposal was rejected | All 3 layers | No | DLQ (reason: rejected) |
| INSERT execution failure | Layer 2 (DLQ RAG) | Yes (RAG-informed) | Rewrite SQL → retry up to 3× → DLQ |
| Column absent from payload | No | No | `NULL` bound |
| Column absent N consecutive runs | No | No | `STALE_COLUMN_CANDIDATE` flag |
| Primary DB unreachable | No | No | `DB_UNAVAILABLE` → job PENDING |

### What counts as drift on an existing column

A value that the column can hold **exactly** is not drift, whatever its JSON type (`app/inspector/column_fit.py`):

| Column | Holds | Conflict |
|---|---|---|
| Integer types | Whole numbers in range: `42`, `2.0`, `"42"` | `1.5`, `"1.0"`, `"pending"`, `"007"`, `true`, out of range |
| `NUMERIC(p,s)` | Numbers and numeric strings with that many digits: `50`, `"19.99"` | `"12 USD"`, `"NaN"`, a string with too many digits |
| `REAL`, `DOUBLE PRECISION` | Numbers and numeric strings that the type stores exactly | `"n/a"`, `9007199254740993` |
| `BOOLEAN` | `true`, and the strings PostgreSQL documents: `"yes"`, `"off"`, `"1"`, ... | `1`, `"maybe"` |
| `DATE` | `"2026-01-02"` | A string with a time of day |
| `TIMESTAMPTZ` | ISO 8601 with or without an offset, up to microseconds; without an offset it is read in the database's time zone | `"soon"`, invalid dates, finer than a microsecond, a number |
| `TIMESTAMP` | ISO 8601 without an offset, or in UTC | Any other offset |
| `UUID` | A UUID string | Any other string |
| `JSON`, `JSONB` | Objects, arrays, and strings that contain one | Other strings, numbers, booleans |
| `TEXT` | Everything; numbers, booleans and JSON are stored as text | — |
| `VARCHAR(n)`, `CHAR(n)` | The same, up to `n` characters | A number or JSON longer than `n` |

If the value does not fit, but a wider type of the same kind holds it (`INT` → `BIGINT`, `NUMERIC(18,4)` → `NUMERIC`, `REAL` → `DOUBLE PRECISION`, `VARCHAR` → `TEXT`), the column is widened. Numeric strings never widen a column. Columns of other types (`INET`, `INTERVAL`, enums, arrays, ...) treat every value as a conflict.

---

## LLM & Embedding Integration

### LLM (DDL generation & self-healing)

**Providers:** Groq (`qwen/qwen3.8-27b`) primary → Gemini (`gemini-3.5-flash`) fallback

**Invoked for:** `NEW_NESTED` DDL, `TYPE_CONFLICT` resolution proposals, self-healing INSERT rewrites

**Never invoked for:** Scalar additions, safe widenings, table bootstrapping, stale flagging, embedding generation

**Trust model:** LLM is a proposal engine only. No LLM output executes without passing through ValidationAgent.

**Circuit breaker:** When OPEN for a provider, DDL node routes affected jobs directly to DLQ. Rule-based paths (scalar, widening) continue unaffected.

### Embedding (semantic memory)

**Provider:** Gemini `gemini-embedding-001` — 768 dimensions, free tier. The pgvector column is fixed at `vector(768)`.

**No fallback:** the local `sentence-transformers` model was removed to keep the image small. If the call fails, the job continues with an empty RAG context, and the memory record is written with an all-zero vector.

**Circuit breaker:** When OPEN for Gemini embedding, SemanticAgent returns empty RAG context with `embedding_model_used: "circuit_open"`.

---

## Dead-Letter Queue

Failed payloads written to `dlq_ingestion_failures`:

| Column | Type | Description |
|---|---|---|
| `id` | BIGSERIAL | Primary key |
| `failed_at` | TIMESTAMPTZ | Failure timestamp |
| `target_table` | TEXT | Intended destination table |
| `raw_payload` | JSONB | Original payload |
| `failure_reason` | TEXT | `TYPE_CONFLICT`, `VALIDATION_REJECTED`, `MAX_RETRIES_EXCEEDED`, `CONSTRAINT_VIOLATION`, `VALUE_NOT_KEPT`, `LLM_CIRCUIT_OPEN`, `LLM_UNAVAILABLE`; rows from older versions may have `SHADOW_COLUMN_EXISTS` |
| `pg_error_message` | TEXT | PostgreSQL error |
| `pg_traceback` | TEXT | Full traceback |
| `retry_count` | INTEGER | Self-healing attempts made |
| `last_attempted_sql` | TEXT | Last INSERT attempted |
| `rag_context_used` | JSONB | RAG examples the HealingAgent retrieved |
| `resolved` | BOOLEAN | Manually marked after investigation |

---

## Schema Version History

Every structural change, and every proposed one (waiting for review or rejected), is logged in `schema_migration_log`:

| Column | Type | Description |
|---|---|---|
| `id` | BIGSERIAL | Primary key |
| `applied_at` | TIMESTAMPTZ | DDL execution time; for `PENDING_REVIEW`, when it was proposed |
| `table_name` | TEXT | Target table |
| `column_name` | TEXT | Payload key the DDL is for (NULL in old rows, whose DDL had run) |
| `ddl_statement` | TEXT | Exact DDL executed or proposed |
| `drift_type` | TEXT | `ADDITIVE_SCALAR`, `TYPE_WIDENING`, `JSONB_FALLBACK`, `LLM_GENERATED` |
| `triggered_by_payload` | JSONB | Payload that caused drift |
| `llm_generated` | BOOLEAN | Whether LLM produced this DDL |
| `semantic_note` | TEXT | Cross-table hints; NULL when the semantic layer did not run, also if Layer 1 chose the type |
| `rag_context_used` | JSONB | RAG examples used in DDL generation |
| `status` | TEXT | `APPLIED`; `PENDING_REVIEW` (proposed, not executed); `ROLLED_BACK` (rejected). Approving a proposal executes it; rejecting undoes nothing |
| `reviewed_by` | TEXT | NULL until manually signed off |

---

## Stale Column Flagging

- `column_presence_log` tracks `last_seen_at` per column
- After N consecutive absent runs (`STALE_COLUMN_THRESHOLD`, default 100), status → `STALE_COLUMN_CANDIDATE`
- No automated column removal ever
- The flag is only a report (`driftengine schema stale`, and a count on the dashboard): dropping a column is left to a person

---

## Database Tables Reference

### System Tables

| Table | Purpose |
|---|---|
| `dlq_ingestion_failures` | Dead-letter queue for failed payloads |
| `schema_migration_log` | Full DDL audit trail with semantic notes |
| `column_presence_log` | Per-column last-seen tracking for stale detection |
| `vector_drift_memory` | pgvector embeddings of drift events, snapshots, DLQ records, validated DDL |
| `vector_semantic_graph` | pgvector cross-table relationship embeddings |
| `ingestion_jobs` | Async job state table (write side) |
| `ingestion_job_writes` | One marker per job whose payload was stored or dead-lettered, so that it happens at most once |
| `analysis_sessions` | Created here too, but unused: the dashboard keeps its analyses in `dashboard_db` |

### `ingestion_jobs`

| Column | Type | Description |
|---|---|---|
| `id` | TEXT PK | UUID job_id |
| `source_id` | TEXT | Ingestion source identifier |
| `target_table` | TEXT | Destination table |
| `raw_payload` | JSONB | Original payload |
| `status` | TEXT | `PENDING` / `RUNNING` / `SUCCESS` / `FAILED` / `CRASHED` |
| `terminal_status` | TEXT | Mirrors `GraphState.terminal_status` |
| `terminal_reason` | TEXT | Human-readable failure reason |
| `enqueued_at` | TIMESTAMPTZ | Job creation time |
| `started_at` | TIMESTAMPTZ | Worker claim time |
| `completed_at` | TIMESTAMPTZ | Graph completion time |
| `worker_id` | TEXT | Worker that processed this job |
| `result` | JSONB | Full terminal state result |

**Indexes:** `(status, enqueued_at DESC)` and `(target_table, status)`

### User Data Tables

Bootstrapped autonomously on first payload for a new `target_table`. Every bootstrapped table starts with:

```sql
id          BIGSERIAL PRIMARY KEY
ingested_at TIMESTAMPTZ DEFAULT CURRENT_TIMESTAMP
```

Subsequent columns are added by the DDL Agent as drift is detected.

---

## Infrastructure

### Docker Compose Services

| Service | Technology | Port | Role |
|---|---|---|---|
| `db` | PostgreSQL 16 + pgvector (`pgvector/pgvector:pg16`) | 5433 (host) → 5432 (container) | Write primary + read pool source |
| `redis` | Redis 7.4 (`redis:7`, digest-pinned) | 6380 (host) → 6379 (container) | Cache, queue, job state, idempotency, circuit breaker state |
| `app` | FastAPI | 8000 | HTTP API; only enqueues jobs |
| `worker` | LangGraph workers (same image as `app`) | — | Runs the graph, one Redis stream per worker |
| `prometheus` | Prometheus v3.13.5 | 9090 | Scrapes the API and the worker; one alert rule |
| `grafana` | Grafana 12.4.15 | 3001 (host) → 3000 (container) | Dashboard and Prometheus datasource, both provisioned |

All ports are published on 127.0.0.1 only. The `app` and `worker` images, Prometheus and Grafana have never been run with the current code; development runs the API and the worker on the host against `db` and `redis` (see [setup](docs/setup/setup.md)).

Compose project name is `driftengine`. The host ports are moved off the defaults (5433, 6380, 3001) so that they do not collide with another PostgreSQL, Redis or web server on the machine.

**Production only (commented out):** `db_replica` — PostgreSQL 16 streaming replica on host port 5434. Full configuration documented in `docker-compose.yml`. Zero application code changes required to activate — swap `replica_pool` DSN only.

### Connection Pools

| Pool | Max connections | Used by |
|---|---|---|
| `primary_pool` | 10 | All graph nodes (reads and writes) |
| `replica_pool` | 20 | All read API endpoints |

### Redis Key Reference

| Key Pattern | Purpose | TTL |
|---|---|---|
| `idempotency:ddl:{sha256}` | DDL dedup (drift fingerprint) | 1 hour |
| `idempotency:req:{client_key}` | Request retry dedup | 24 hours |
| `ratelimit:{source_id}:m:{minute}`, `...:b:{10 s bucket}` | Rate limit windows per source | End of the window |
| `job:{job_id}:status` | Job state | 48 hours |
| `job:{job_id}:result` | Final job result | 48 hours |
| `schema_cache:{table_name}` | Schema snapshot (semantic node only) | 30 seconds |
| `circuit:{provider}:state` | Circuit breaker state | No TTL (managed) |
| `circuit:{provider}:failure_count` | Failure counter | 60s window |

### RAM Budget

| Component | Reserved RAM |
|---|---|
| FastAPI + LangGraph + workers | ~400 MB |
| PostgreSQL 16 + pgvector | 600 MB – 1 GB |
| Redis 7 | ~50 MB |
| Prometheus + Grafana | ~200 MB |
| LLM inference (Groq / Gemini — external) | 0 MB |
| Embedding (Gemini — external) | 0 MB |
| **Total** | **~1.7 GB worst case** |

These are estimates, not measurements.

---

## CAP Theorem Position

**This system is CP — Consistent + Partition Tolerant.**

| Scenario | Behaviour | Justification |
|---|---|---|
| Primary DB unreachable | Job → `PENDING`; graph does not execute | Connectivity guard fires — no migration against unknown schema |
| Replica pool unreachable | Read endpoints → 503 | Refused rather than served stale |
| Redis unreachable or hanging | `POST /ingest` and `GET /queue/depth` → 503; job reads fall back to the database; workers wait and resume | The queue is in Redis: a payload that cannot be queued is refused, not lost |
| LLM provider unreachable | Circuit breaker OPEN; affected jobs → DLQ | LLM availability sacrificed; rule-based paths continue |
| Concurrent DDL, same table | Consistent hashing → single worker owns table | No split-brain migrations across workers |

**The CP guarantee is the combination of two mechanisms:**
1. Connectivity guard — no graph execution when primary is unreachable
2. Consistent hashing — no concurrent DDL on the same table across workers

A `SELECT 1` liveness probe alone is not a CP guarantee. DDL consistency under concurrency requires the serialization layer.

**Hybrid reality:** The write path is CP-optimized — availability is sacrificed when the primary is unreachable. The read path is AP-optimized — `replica_pool` serves eventually-consistent data with no read-your-writes guarantee. This hybrid is explicit by design.

**What this system does not guarantee:**
- No read-your-writes on the replica read path
- No DDL atomicity across multiple tables simultaneously
- No sub-second consistency under high concurrency on a hot table
- No automatic primary failover — if primary fails permanently, jobs queue indefinitely until manual intervention

---

## Design Decisions

| Decision | Choice | Rationale |
|---|---|---|
| Orchestration | LangGraph supervisor graph | Stateful, conditional routing, clean agent boundaries, native Python async |
| Semantic analysis | Three layers: naming conventions → RAG → cross-table graph | Fast path (Layer 1) for common cases; deep path only when needed |
| Vector store | pgvector in existing PostgreSQL | Zero additional container; cosine similarity sufficient |
| Embedding model | Gemini `gemini-embedding-001`, no fallback | Free tier; a local model added ~2.5 GB to the image, and jobs run without RAG context when it is down |
| LLM call threshold | Rule-based for scalar drift; LLM only for nested, conflicts, self-healing | Minimizes latency and API quota; LLM calls enriched with RAG |
| Validation layer | Mandatory three-stage gate for all LLM output | LLM is proposal engine only; validation is the trust boundary |
| Type narrowing | Safe widenings auto-execute; conflicts → DLQ + human review, executed only on approval | Follows PostgreSQL practice; prevents silent data corruption |
| INSERT strategy | Explicit column mapping — never `json_populate_record` | Full auditability; precise failure point for self-healing |
| Concurrency (single process) | Per-table FCFS `asyncio.Lock` | Prevents DDL races within a single worker without heavyweight locking |
| Concurrency (multi-worker) | Consistent hashing of `target_table` to fixed worker | Preserves FCFS guarantee across worker pool without TTL/heartbeat complexity |
| Stale columns | Flag after N runs; no auto-drop; double verification | Sparse payload patterns must not trigger destructive DDL |
| Memory writes | MemoryAgent always final node | Every outcome — success or failure — captured for future RAG |
| API response model | Async 202 + job polling | Blocking on 30–45s LLM calls is not acceptable |
| Queue backend | Redis Streams consumer groups | PEL crash recovery, consumer groups, message replay |
| Idempotency — DDL | Drift fingerprint hash (SHA-256 over drift items) | Dedup schema migrations, not row insertions |
| Idempotency — requests | Client-supplied `X-Idempotency-Key` | Server cannot know if two identical payloads are a retry or distinct events |
| CQRS read separation | Read-only pool on primary; streaming replica in production | A replica needs only a DSN change, no code change |
| Schema cache TTL | 30 seconds | Schema staleness is a correctness problem — 5 min is unsafe |
| Schema cache scope | `semantic_node.py` only (pre-DDL) | `insert_builder.py` must always re-query live |
| OTel exporter | `ConsoleSpanExporter` locally; OTLP in production | Instrumentation code is the signal; one-line swap for production |
| Circuit breaker state | Redis-backed | Shared across workers; survives worker restarts |

---

## Verification Scenarios

### Scenario 1 — Initial Table Bootstrapping
**Payload:** `{ "order_id": 1001, "amount": 49.99, "customer_id": 42 }`

**Expected:** Table `orders` bootstrapped. Inspector produces `NEW_SCALAR` for all keys. Layer 1: `order_id` and `customer_id` → `BIGINT`. `amount` → `DOUBLE PRECISION` from its value: the name does not end in `_amount`. Rule-based DDL for all three. Validation passes. INSERT succeeds. MemoryAgent writes three `DRIFT_EVENT` records and one `SCHEMA_SNAPSHOT`. No LLM call.

### Scenario 2 — Scalar Drift with Layer 1 Override
**Payload:** `{ "order_id": 1002, "discount_code": "SUMMER10", "shipped_at": "2026-09-17T10:00:00Z" }`

**Expected:** `discount_code` → `NEW_SCALAR`, raw `TEXT`, no Layer 1 match → `ADD COLUMN discount_code TEXT`. `shipped_at` → `NEW_SCALAR`, raw `TEXT`, Layer 1 `*_at` override → `TIMESTAMPTZ` → `ADD COLUMN shipped_at TIMESTAMPTZ`. Both rule-based. No LLM. `semantic_note` stays NULL: a scalar override is not logged there.

### Scenario 3 — Nested Object with RAG-Informed DDL
**Payload:** `{ "order_id": 1003, "shipping_updates": [{"status": "shipped", "ts": "2026-09-17T10:00:00Z"}] }`

**Expected:** `shipping_updates` → `NEW_NESTED`. SemanticAnalysisAgent runs all 3 layers. Layer 1: `*_updates` → JSONB. Layer 2: pgvector retrieves similar past events. LLM called with RAG examples. Proposes `ADD COLUMN shipping_updates JSONB`. `llm_generated: true`, `rag_context_used: [...]` in log.

### Scenario 4 — Type Conflict with PENDING_REVIEW
**Payload:** `{ "order_id": 1004, "amount": "pending" }`

**Expected:** `amount` → `TYPE_CONFLICT` (column `DOUBLE PRECISION`, incoming `TEXT`). SemanticAnalysisAgent retrieves past conflict resolutions. LLM proposes resolution. `requires_human_review: True`. The proposal is logged with `status: PENDING_REVIEW` and not executed: the table is unchanged. Payload → DLQ with `failure_reason: TYPE_CONFLICT`; terminal status `DLQ`. MemoryAgent writes `DLQ_RECORD`.

**Repeat:** `{ "order_id": 1005, "amount": "waived" }` → DLQ with `TYPE_CONFLICT` again, without an LLM call or a second proposal. `{ "order_id": 1006, "amount": 50 }` and `"amount": "50.00"` fit the column and succeed.

**Review:** approving the proposal changes the column to `TEXT`; `{ "order_id": 1007, "amount": "waived" }` then succeeds. After rejecting it instead, the same payload → DLQ with a reason that says the change was rejected, again without an LLM call.

### Scenario 5 — Self-Healing with RAG Context
**Payload:** Passes inspection but fails at INSERT (value exceeds constraint).

**Expected:** HealingAgent embeds error, queries `vector_drift_memory` for similar `DLQ_RECORD` entries. RAG context injected into `PROMPT_SELF_HEAL`. LLM rewrites INSERT. ValidationAgent checks rewrite. Retry up to 3×. On exhaustion: DLQ with `rag_context_used` populated.

### Scenario 6 — Concurrent Drift, Same Table
**Setup:** Two requests arrive simultaneously, both with a new scalar field on `orders`.

**Expected:** Consistent hashing routes both to the same worker. FCFS queue serializes them within the worker. First completes full graph. Second re-runs InspectorAgent — finds column already added — `NO_DRIFT` → direct INSERT. No DDL race.

### Scenario 7 — Cross-Table Semantic Hint
**Setup:** Table `customers` exists (every table DriftEngine creates has an `id` primary key). Table `orders` receives a payload with `customer_id` and a nested object, which makes the semantic layer run. Needs an LLM key.

**Expected:** SemanticAnalysisAgent matches `orders.customer_id` to `customers.id`. Confidence 0.75 > 0.7: MemoryAgent writes an `INFERRED_FK` row to `vector_semantic_graph`, and `schema_migration_log.semantic_note` includes the hint. No constraint is added.

---

## Documentation

| File | Description |
|---|---|
| [`docs/architecture/guide.md`](docs/architecture/guide.md) | Architecture and contributor guide — node contracts, GraphState, safety invariants |
| [`docs/extended-features/plan.md`](docs/extended-features/plan.md) | Full extended architecture specification — all 9 layers, implementation phases, decision log |
| [`docs/testing/testing-plan.md`](docs/testing/testing-plan.md) | Unit and integration testing plan across all layers |
| [`docs/testing/scenario-tests.md`](docs/testing/scenario-tests.md) | 7 live scenario test definitions with expected assertions |
| [`docs/testing/stress-test-plan.md`](docs/testing/stress-test-plan.md) | 50-payload SaaS stress test plan (Phases A–D) |
| [`docs/testing/stress-test-results.md`](docs/testing/stress-test-results.md) | Results of the integration scenarios and of the stress test |
| [`docs/extended-features/cli-spec.md`](docs/extended-features/cli-spec.md) | The `driftengine` command line: commands, output, exit codes |
| [`docs/setup/setup.md`](docs/setup/setup.md) | Local development setup, Docker Compose, environment variables |
| [`docs/operations/demo.md`](docs/operations/demo.md) | Live demo guide — all scenarios, payloads, curl commands, dashboard walkthrough |
| [`docs/operations/demo-ready.md`](docs/operations/demo-ready.md) | Demo readiness checklist and system status verification |
| [`docs/operations/dashboard.md`](docs/operations/dashboard.md) | Dashboard frontend documentation |
| [`docs/operations/dependency-reduction.md`](docs/operations/dependency-reduction.md) | Why the local embedding fallback was removed |

---

## License

[MIT](LICENSE) © 2026 Anirudha Joshi

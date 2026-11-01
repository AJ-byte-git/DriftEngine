# Extended System Design Plan
## Autonomous Schema Drift & ETL Migration Engine — Advanced Architecture

> This document is the confirmed scope for advancing the system to FAANG/Netflix/Uber-level
> system design. All decisions below are locked in. Implementation follows this plan exactly.
> Do not deviate without updating this document first.

---

## Table of Contents

- [Architecture Overview](#architecture-overview)
- [Decision Log](#decision-log)
- [Infrastructure: 3-Database Model](#infrastructure-3-database-model)
- [Layer 1 — Multi-Source Ingestion & Schema Normalization](#layer-1--multi-source-ingestion--schema-normalization)
- [Layer 2 — Idempotency & Rate Limiting](#layer-2--idempotency--rate-limiting)
- [Layer 3 — Async Job Queue & Worker Pool](#layer-3--async-job-queue--worker-pool)
- [Distributed DDL Serialization](#distributed-ddl-serialization)
- [Layer 4 — LangGraph Graph Engine (existing, extended)](#layer-4--langgraph-graph-engine-existing-extended)
- [GraphState Extensions](#graphstate-extensions)
- [Layer 5 — Storage Layer (CP-mode, Async Replication)](#layer-5--storage-layer-cp-mode-async-replication)
- [Layer 6 — Caching Strategy](#layer-6--caching-strategy)
- [Layer 7 — Resilience Patterns](#layer-7--resilience-patterns)
- [Layer 8 — Observability](#layer-8--observability)
- [Layer 9 — CQRS Read Layer](#layer-9--cqrs-read-layer)
- [New Module Breakdown](#new-module-breakdown)
- [Updated Docker Compose Topology](#updated-docker-compose-topology)
- [CAP Theorem Position](#cap-theorem-position)
- [Implementation Phases](#implementation-phases)
- [What This Demonstrates (Interview Signal Map)](#what-this-demonstrates-interview-signal-map)

---

## Architecture Overview

```
┌─────────────────────────────────────────────────────────────────────────┐
│  INGESTION LAYER — Multiple Sources, Different Schemas                  │
│                                                                         │
│  Source A (flat JSON)   Source B (nested JSON)   Source C (key-value)  │
│         │                      │                        │              │
│         └──────────────────────┴────────────────────────┘              │
│                                │                                        │
│                    ┌───────────▼────────────┐                          │
│                    │  Source Router         │                          │
│                    │  + Schema Normalizer   │                          │
│                    │  (per-source adapter)  │                          │
│                    └───────────┬────────────┘                          │
└───────────────────────────────────────────────────────────────────────-┘
                                 │
┌────────────────────────────────▼────────────────────────────────────────┐
│  GATEWAY LAYER                                                           │
│                                                                          │
│  ┌─────────────────┐    ┌──────────────────┐    ┌───────────────────┐  │
│  │ Rate Limiter    │    │ Idempotency      │    │ Backpressure      │  │
│  │ (Redis token    │───▶│ Check            │───▶│ Guard             │  │
│  │  bucket)        │    │ (Redis dedup)    │    │ (queue depth)     │  │
│  └─────────────────┘    └──────────────────┘    └─────────┬─────────┘  │
│                                                            │            │
│                                               202 Accepted + job_id    │
└────────────────────────────────────────────────────────────────────────┘
                                                             │
┌────────────────────────────────────────────────────────────▼───────────┐
│  QUEUE LAYER (Redis Streams)                                            │
│                                                                         │
│  ┌──────────────────────────────────────────────────────────────────┐  │
│  │  Redis Stream: ingestion_jobs                                    │  │
│  │  Consumer Group: graph_workers                                   │  │
│  │                                                                  │  │
│  │  Worker 1 │ Worker 2 │ Worker 3 │ ... │ Worker N                │  │
│  │  (each runs full LangGraph graph independently)                  │  │
│  └──────────────────────────────────────────────────────────────────┘  │
└─────────────────────────────────────────────────────────────────────────┘
                                 │
┌────────────────────────────────▼────────────────────────────────────────┐
│  GRAPH ENGINE LAYER (existing LangGraph — extended)                     │
│                                                                          │
│  inspector → semantic → ddl → validation → execution → healing → memory │
│                                                                          │
│  Each node now emits OpenTelemetry spans                                │
│  Circuit breakers wrap all external calls (Groq, Gemini)               │
└─────────────────────────────────────────────────────────────────────────┘
                                 │
┌────────────────────────────────▼────────────────────────────────────────┐
│  STORAGE LAYER                                                           │
│                                                                          │
│  ┌──────────────────────┐  ┌──────────────────┐  ┌──────────────────┐  │
│  │ PostgreSQL PRIMARY   │  │ PostgreSQL READ   │  │ Redis            │  │
│  │                      │  │ REPLICA           │  │                  │  │
│  │ - User data tables   │  │                   │  │ - Schema cache   │  │
│  │ - schema_migration   │──│ - Async replica   │  │ - Job state      │  │
│  │   _log               │  │ - Dashboard reads │  │ - Idempotency    │  │
│  │ - dlq_ingestion      │  │ - Audit queries   │  │   keys           │  │
│  │   _failures          │  │ - CQRS read model │  │ - Rate limiter   │  │
│  │ - column_presence    │  │                   │  │ - Circuit state  │  │
│  │   _log               │  │                   │  │ - Session/TTL    │  │
│  │ - vector_drift_      │  │                   │  │                  │  │
│  │   memory (pgvector)  │  │                   │  │                  │  │
│  │ - vector_semantic    │  │                   │  │                  │  │
│  │   _graph             │  │                   │  │                  │  │
│  └──────────────────────┘  └──────────────────┘  └──────────────────┘  │
└─────────────────────────────────────────────────────────────────────────┘
                                 │
┌────────────────────────────────▼────────────────────────────────────────┐
│  OBSERVABILITY LAYER                                                     │
│                                                                          │
│  OpenTelemetry Collector → Prometheus → Grafana                         │
│  Structured JSON logs → per trace_id, per agent node                   │
└─────────────────────────────────────────────────────────────────────────┘
```

---

## Decision Log

| # | Decision | Choice | Rationale |
|---|---|---|---|
| 1 | 3rd database | PostgreSQL read replica | Enables CQRS read separation without adding a new DB engine |
| 2 | Multi-source payload shape | Different schemas from different source systems | Requires source router + normalizer before graph entry |
| 3 | Sharding | Skipped | Per-table FCFS locks already serialize naturally; sharding adds complexity without benefit at current scale |
| 4 | CAP theorem position | CP (Consistent + Partition Tolerant) | Schema migration must never execute with a stale or unreachable schema snapshot |
| 5 | Load balancing layer | Queue layer (multiple graph workers) | Graph execution is the bottleneck; worker pool scales it horizontally |
| 6 | Replication model | Async | Primary ACKs immediately; replica catches up; acceptable for read-replica use case |
| 7 | Queue backend | Redis Streams | Already adding Redis; consumer groups give exactly the worker pool semantics needed |
| 8 | API response model | Async job (202 + polling) | Blocking on 30–45s LLM calls is not acceptable; job pattern decouples ingestion from execution |
| 9 | Distributed DDL serialization | Consistent hashing of `target_table` to fixed worker | Preserves existing per-table asyncio.Lock FCFS guarantee across worker pool without TTL/heartbeat complexity of Redis SETNX |

---

## Infrastructure: 3-Database Model

### Database 1 — PostgreSQL Primary (Write DB)

**Responsibility:** All writes. Single source of truth for schema state.

- User data tables (bootstrapped and migrated by the graph)
- `schema_migration_log` — DDL audit trail
- `dlq_ingestion_failures` — dead-letter queue
- `column_presence_log` — stale column tracking
- `vector_drift_memory` — pgvector RAG memory
- `vector_semantic_graph` — pgvector cross-table relationships
- `ingestion_jobs` — job state table (write side)

**CP guarantee enforced here:** InspectorAgent checks DB reachability before any graph execution begins. If primary is unreachable, job moves to `PENDING` state — never executes with stale schema.

### Database 2 — PostgreSQL Read Pool (CQRS Separation)

**Responsibility:** All reads that do not require write consistency.

- Dashboard queries (migration history, DLQ contents, schema snapshots)
- Audit trail reads (`GET /schema/{table}/history`)
- Stale column report reads
- `GET /jobs/{job_id}/status` — job status reads (after Redis TTL expiry)

**Implementation (local / Docker Compose):** A dedicated read-only connection pool pointing at the same PostgreSQL primary. This is `replica_pool` in `app/db/connection.py` — a separate pool instance with `min_size=2, max_size=20`, configured read-only via `options="-c default_transaction_read_only=on"`. No second DB container required.

**CQRS separation:** All read endpoints in `app/routers/` use `replica_pool`. All write-path graph nodes use `primary_pool`. Two separate pool instances enforce the read/write boundary at the application layer.

**Production design note:** In a production deployment, `replica_pool` would point at a genuine PostgreSQL streaming replica (`wal_level=replica`, `max_wal_senders=3`, dedicated `replicator` role, `recovery.conf` on the standby). The application code — two pools, CQRS routing, `X-Data-Source` headers — is identical whether the read pool points at the same primary or a real replica. The pattern is what matters; the replica is an infrastructure concern.

> See commented-out replica configuration in `docker-compose.yml` for what the production setup would look like.

### Database 3 — Redis

**Responsibility:** All ephemeral, high-frequency, low-latency state.

| Key Pattern | Purpose | TTL |
|---|---|---|
| `idempotency:ddl:{sha256_of_drift_fingerprint}` | DDL dedup — skip re-migration if same schema drift already handled | 1 hour |
| `idempotency:req:{client_supplied_key}` | Request retry dedup — client-supplied `X-Idempotency-Key` | 24 hours |
| `ratelimit:{source_id}:{window}` | Token bucket per source | 1 minute window |
| `job:{job_id}:status` | Job state (PENDING/RUNNING/DONE/FAILED) | 48 hours |
| `job:{job_id}:result` | Final job result payload | 48 hours |
| `schema_cache:{table_name}` | Hot schema snapshot (column name → PG type) | 30 seconds |
| `circuit:{provider}:state` | Circuit breaker state (CLOSED/OPEN/HALF_OPEN) | No TTL (managed) |
| `circuit:{provider}:failure_count` | Failure counter for circuit breaker | 60 second window |
| `queue_depth` | Current ingestion queue depth counter | No TTL |

---

## Layer 1 — Multi-Source Ingestion & Schema Normalization

### Problem

Different source systems send different payload shapes. Source A sends flat JSON. Source B sends nested JSON with metadata envelopes. Source C sends key-value pairs with type annotations. All must produce a normalized `{payload: dict, target_table: str, source_id: str}` before entering the graph.

### New Components

**`app/ingestion/source_router.py`**
- Reads `X-Source-ID` header (or `source_id` in body) to identify the source
- Dispatches to the correct adapter

**`app/ingestion/adapters/`**
- `base_adapter.py` — abstract `SourceAdapter` interface with `normalize(raw_body: bytes) -> NormalizedPayload`
- `flat_json_adapter.py` — fully implemented: pass-through, extracts `target_table` from body, minimal normalization
- `nested_json_adapter.py` — interface defined, not implemented. Would unwrap metadata envelope and extract `target_table` from a nested field (e.g. `body["meta"]["table"]`)
- `key_value_adapter.py` — interface defined, not implemented. Would convert `[{key, value, type}]` array to plain dict

**`app/ingestion/schema_normalizer.py`**
- After adapter runs, validates that the normalized payload has `target_table` (string) and `payload` (dict)
- Rejects payloads missing required fields before they enter the queue
- Returns `NormalizedPayload` dataclass

### Flow

```
POST /ingest
  → read X-Source-ID header
  → source_router selects adapter
  → adapter.normalize(raw_body) → NormalizedPayload
  → schema_normalizer.validate(NormalizedPayload)
  → pass to gateway layer
```

---

## Layer 2 — Idempotency & Rate Limiting

### Idempotency

Idempotency covers two distinct problems. They are handled separately.

---

#### Part A — DDL Deduplication (server-side, automatic)

**Goal:** If the same schema migration has already been applied for a given table, do not re-run DDL generation for an identical drift event. Prevents double-migrating the same column on rapid retries from the same source.

**Key:** `SHA-256(source_id + target_table + drift_fingerprint)`

Where `drift_fingerprint` is computed from the detected drift items — not the raw payload. Specifically: `sorted([(col, drift_type, inferred_type) for each DriftItem])`. This fingerprints *what changed in the schema*, not *what data arrived*.

**Flow:**
1. InspectorAgent produces `DriftReport`
2. DDL node computes `drift_fingerprint` from drift items
3. `GET idempotency:ddl:{sha256}` from Redis
4. If exists → skip DDL generation, return cached `DDLProposal` (schema already migrated)
5. If not exists → proceed, write key after DDL commits successfully (TTL: 1 hour)

**Why not the raw payload:** `{order_id: 1, amount: 99.99}` arriving twice from an upstream retry is two legitimate records that must both be inserted. Hashing the payload and deduplicating would cause silent data loss. DDL dedup keys on the *schema change*, not the data.

**Implementation:** `app/gateway/idempotency.py` — `ddl_dedup()` function

---

#### Part B — Request Retry Deduplication (client-supplied key)

**Goal:** Allow upstream clients to safely retry a failed HTTP request without re-processing the payload. Client controls when deduplication applies.

**Mechanism:** Client sends `X-Idempotency-Key: <uuid>` header on the original request and any retries. Server caches the job result against this key.

**Flow:**
1. Check `X-Idempotency-Key` header — if absent, skip (non-idempotent request)
2. `GET idempotency:req:{key}` from Redis
3. If exists → return cached `{job_id, status, result}` immediately (200, not 202)
4. If not exists → proceed, write key with `job_id` after job is enqueued (TTL: 24 hours)

**Why client-supplied:** The server cannot know whether two identical payloads are a retry of the same business event or two separate events. Only the client knows. This matches the standard used by Stripe, Braintree, and other production APIs.

**Implementation:** `app/gateway/idempotency.py` — `request_dedup()` function

### Rate Limiting

**Algorithm:** Token bucket per `source_id`

**Limits (configurable via env):**
- Default: 100 requests / minute per source
- Burst: 20 requests / 10 seconds per source

**Flow:**
1. `INCR ratelimit:{source_id}:{current_minute_window}` with `EXPIREAT` at window boundary
2. If count > limit → return `429 Too Many Requests` with `Retry-After` header
3. If under limit → proceed

**Implementation:** `app/gateway/rate_limiter.py`

### Backpressure Guard

**Goal:** Prevent unbounded queue growth when workers are slower than producers.

**Mechanism:**
- `INCR queue_depth` on enqueue, `DECR` on worker pickup
- If `queue_depth > MAX_QUEUE_DEPTH` (configurable, default 500) → return `503 Service Unavailable` with `Retry-After: 30`

**This is the system saying "I am at capacity" — a hard CP-consistent backpressure signal.**

**Implementation:** `app/gateway/backpressure.py`

---

## Layer 3 — Async Job Queue & Worker Pool

### Why Redis Streams (not a simple list)

Redis Streams provide:
- **Consumer groups** — multiple workers claim jobs without duplication
- **Acknowledgement** — job not removed until worker ACKs completion
- **Pending entries list (PEL)** — if a worker crashes mid-job, the job re-surfaces for another worker after a timeout
- **Message replay** — past jobs visible for debugging

### Job Lifecycle

```
PENDING   → job enqueued in Redis Stream, idempotency key written
RUNNING   → worker claims job via XREADGROUP, sets job:{id}:status = RUNNING
SUCCESS   → graph completes, worker writes result, ACKs stream entry
FAILED    → graph terminal_status DLQ or PENDING_REVIEW, worker writes result, ACKs
CRASHED   → worker dies, PEL entry reclaimed by another worker after 60s timeout
```

### Endpoints

| Method | Path | Description |
|---|---|---|
| `POST /ingest` | | Accept payload, return `{job_id, status: "PENDING"}` (202) |
| `GET /jobs/{job_id}` | | Poll job status and result |
| `GET /jobs/{job_id}/result` | | Full result once terminal |
| `GET /queue/depth` | | Current queue depth (ops visibility) |

### Worker Pool

**`app/workers/graph_worker.py`**
- Each worker runs as an independent asyncio task (or process)
- Claims one job at a time from the consumer group
- Runs `compiled.ainvoke(initial_state)` 
- Writes result to Redis (`job:{id}:result`) and to `ingestion_jobs` table on primary
- ACKs the stream entry on completion
- On crash/timeout: PEL reclaim by sibling worker

**`app/workers/worker_manager.py`**
- Spawns N workers on startup (configurable via `WORKER_COUNT` env var, default 3)
- Health-checks each worker coroutine
- Restarts crashed workers

### Load Balancing at Queue Layer

Redis Streams consumer group distributes jobs across workers in round-robin by default. Workers self-select the next available job — this is pull-based load balancing. No external load balancer needed at this layer.

---

## Distributed DDL Serialization

> This is the most critical correctness requirement introduced by the worker pool. It must be resolved before any worker implementation begins.

### The Problem

The existing system serializes schema migrations using a per-table `asyncio.Lock` in `app/queue/fcfs.py`. This lock is **process-local** — it only serializes within a single Python process. Once graph execution moves into a Redis Streams worker pool, multiple workers can independently claim jobs targeting the same table. Each worker acquires its own local lock, which means nothing to the other workers. The DDL race condition the FCFS queue was designed to prevent is silently reintroduced.

**Concrete failure scenario:**
1. Worker A claims job for `orders` — acquires local lock, runs InspectorAgent, finds `amount` is `NEW_SCALAR`
2. Worker B claims job for `orders` simultaneously — acquires its own local lock, runs InspectorAgent, also finds `amount` is `NEW_SCALAR`
3. Both workers generate `ALTER TABLE orders ADD COLUMN amount DOUBLE PRECISION`
4. Worker A executes DDL — succeeds
5. Worker B executes DDL — `ERROR: column "amount" already exists`
6. Worker B routes to DLQ — legitimate payload lost

### Chosen Solution — Consistent Hashing of `target_table` to Fixed Worker

**Decision:** All jobs for the same `target_table` are always routed to the same worker. A given worker owns a stable set of tables. Within a worker, the existing `asyncio.Lock` FCFS queue continues to serialize per-table as before.

**Why this over Redis SETNX distributed lock:**
- No TTL management required — no risk of a slow LLM call expiring a lock mid-DDL
- No heartbeat task — no background coroutine needed per job
- No lock release on crash — no PEL-like recovery needed for the lock itself
- Simpler to reason about — table ownership is static, not dynamic
- The existing `asyncio.Lock` FCFS mechanism is fully preserved within each worker

**How it works:**

```python
# worker_manager.py — at startup
def assign_worker(target_table: str, worker_count: int) -> int:
    # Consistent hash: table name → worker index
    return int(hashlib.md5(target_table.encode()).hexdigest(), 16) % worker_count

# When enqueuing a job, tag it with its assigned worker:
worker_id = assign_worker(target_table, WORKER_COUNT)
# Redis Stream entry includes: {"job_id": ..., "target_table": ..., "worker_id": worker_id}

# Each worker only reads jobs tagged with its own worker_id:
# XREADGROUP GROUP graph_workers worker_{N} — filtered by worker_id field
```

**Worker startup:** `worker_manager.py` spawns `WORKER_COUNT` workers (default 3). Each worker is assigned an index (0, 1, 2). Each worker reads only stream entries where `worker_id == its own index`.

**Behaviour on worker crash:** PEL reclaim reassigns the job to the same `worker_id` — not to any worker. `worker_manager.py` restarts the crashed worker before reclaiming its PEL entries, ensuring the table ownership contract is maintained during recovery.

**Tradeoff acknowledged:** If one table receives a disproportionate share of traffic (hot table), its assigned worker becomes a bottleneck. This is acceptable at this scale — the system is designed for schema migration workloads where DDL events are rare, not for high-frequency OLTP throughput. For a hot-table scenario at production scale, the upgrade path is sharding by `(target_table, payload_hash)` range — documented as a future improvement, not implemented here.

### Impact on Existing FCFS Module

`app/queue/fcfs.py` — **no changes required.** The per-table `asyncio.Lock` continues to operate exactly as before, now correctly scoped to a single worker process. The distributed serialization layer (consistent hashing) ensures no two workers ever contend on the same table.

---

## Layer 4 — LangGraph Graph Engine (existing, extended)

Existing 7-node graph is preserved exactly. Extensions:

### Changes to existing nodes

- Every node function wraps its logic in an OpenTelemetry span
- `inspector_node.py` — adds connectivity check before any DB query (fail fast if primary unreachable)
- `semantic_node.py` — schema cache read from Redis before querying primary (pre-DDL only)
- `execution_node.py` — schema cache invalidated after successful DDL commit
- `memory_node.py` — handles `"DB_UNAVAILABLE"` terminal status (see GraphState Extensions below)

---

## GraphState Extensions

> GraphState is a locked contract per `docs/architecture/agent-guide.md`. All field additions require developer approval before implementation. This section is that approval — it defines every new field precisely.

### Updated `GraphState` TypedDict

The following fields are added to `app/graph/state.py`:

```python
class GraphState(TypedDict):
    # ── Input ──────────────────────────────────────────────
    payload: dict
    target_table: str
    source_id: str              # NEW — identifies the ingestion source (from X-Source-ID header)
    job_id: str                 # NEW — UUID assigned at enqueue time, flows through graph for tracing

    # ── Connectivity Guard output ──────────────────────────
    db_reachable: bool          # NEW — set by connectivity_guard_node before inspector runs

    # ── InspectorAgent output ──────────────────────────────
    drift_report: DriftReport | None

    # ── SemanticAnalysisAgent output ───────────────────────
    semantic_context: SemanticContext | None

    # ── DDLAgent output ────────────────────────────────────
    ddl_proposal: DDLProposal | None

    # ── ValidationAgent output ─────────────────────────────
    validation_result: ValidationResult | None

    # ── ExecutionAgent output ──────────────────────────────
    insert_statement: InsertStatement | None
    execution_error: InsertExecutionError | None

    # ── HealingAgent state ─────────────────────────────────
    heal_attempts: int
    last_heal_sql: str | None

    # ── MemoryAgent ────────────────────────────────────────
    memory_written: bool

    # ── Terminal ───────────────────────────────────────────
    terminal_status: TerminalStatus | None
    terminal_reason: str | None
```

### Updated `terminal_status` Type

`terminal_status` is promoted from a bare `str` to a `Literal` type in `state.py`:

```python
from typing import Literal

TerminalStatus = Literal["SUCCESS", "DLQ", "PENDING_REVIEW", "DB_UNAVAILABLE"]
```

Every node and router that branches on `terminal_status` must be updated to handle all four values. **`"DB_UNAVAILABLE"` is a new value** — any unhandled branch will silently skip writes, exactly as documented in HANDOFF Entry 16 where `terminal_status=None` caused MemoryAgent to write nothing.

### MemoryAgent — `DB_UNAVAILABLE` Handling

When `terminal_status == "DB_UNAVAILABLE"`, MemoryAgent must:
- **Skip all pgvector writes** — the primary was unreachable; writing to it is unsafe
- **Log the partition event** — `logger.warning("connectivity_guard: primary unreachable, job_id=%s", state["job_id"])`
- **Set `memory_written: False`** — do not claim the write succeeded
- **Not raise** — MemoryAgent never raises regardless of terminal status

```python
# memory_node.py — new branch
if state["terminal_status"] == "DB_UNAVAILABLE":
    logger.warning(
        "connectivity_guard fired — primary unreachable. "
        "Skipping all pgvector writes. job_id=%s table=%s",
        state["job_id"], state["target_table"]
    )
    return {**state, "memory_written": False}
```

### Initialisation in worker

`graph_worker.py` initialises all new fields before calling `compiled.ainvoke()`:

```python
initial_state = {
    "payload": job["payload"],
    "target_table": job["target_table"],
    "source_id": job["source_id"],       # NEW
    "job_id": job["job_id"],             # NEW
    "db_reachable": False,               # NEW — set True by connectivity_guard_node on success
    "drift_report": None,
    "semantic_context": None,
    "ddl_proposal": None,
    "validation_result": None,
    "insert_statement": None,
    "execution_error": None,
    "heal_attempts": 0,
    "last_heal_sql": None,
    "memory_written": False,
    "terminal_status": None,
    "terminal_reason": None,
}
```

### New node: `connectivity_guard_node.py`

Runs before `inspector` as the graph entry point. Confirms the primary is reachable before any graph execution begins:

```python
async def connectivity_guard_node(state: GraphState) -> GraphState:
    # Attempt a lightweight query against primary
    # SELECT 1 with 2s timeout
    # On success → set db_reachable = True, continue to inspector
    # On failure → set db_reachable = False, terminal_status = "DB_UNAVAILABLE"
    # Supervisor routes DB_UNAVAILABLE directly to END
```

**What this guarantees:** The primary was reachable at the moment graph execution began. Jobs are never dispatched against an unreachable database.

**What this does not guarantee:** It is not a consistency guarantee. It does not prevent another worker from being mid-DDL between this check and the `information_schema` query in InspectorAgent. DDL consistency is enforced by the consistent hashing serialization described in the Distributed DDL Serialization section — not by this node.

**Naming:** This node is a *connectivity guard*, not a *CP guard*. Calling `SELECT 1` a CP guarantee is incorrect — `SELECT 1` is a TCP liveness probe. The system's CP guarantee is the combination of this node (no execution against unreachable DB) and the consistent hashing serialization (no concurrent DDL on the same table).

---

## Layer 5 — Storage Layer (CP-mode, Async Replication)

### PostgreSQL Primary — Connection Pool

**`app/db/connection.py`** — extended to maintain two pools:

```python
primary_pool   # write pool — used by all graph nodes
replica_pool   # read pool — used by all router read endpoints
               # points at the same primary locally; would point at a
               # streaming replica in production (see docker-compose.yml comment)
```

Pool sizing: primary 10 connections, replica_pool 20 connections (reads are cheaper, more concurrent).

### PostgreSQL Read Pool — CQRS Boundary

**Local setup:** `replica_pool` connects to the same primary with `default_transaction_read_only=on`. Any write attempted through this pool will be rejected at the connection level — enforcing the CQRS boundary in code, not just by convention.

**Production note:** Replace the `replica_pool` DSN with the streaming replica's DSN. Zero application code changes required — the pool swap is purely configuration.

**No `X-Replica-Lag-Warning` header locally** — there is no replication lag when both pools point at the same instance. The header is documented for the production replica path only.

### New table: `ingestion_jobs`

```sql
CREATE TABLE ingestion_jobs (
    id              TEXT PRIMARY KEY,         -- UUID job_id
    source_id       TEXT NOT NULL,
    target_table    TEXT NOT NULL,
    raw_payload     JSONB NOT NULL,
    status          TEXT NOT NULL,            -- PENDING | RUNNING | SUCCESS | FAILED | CRASHED
    terminal_status TEXT,                     -- mirrors GraphState.terminal_status
    terminal_reason TEXT,
    enqueued_at     TIMESTAMPTZ DEFAULT NOW(),
    started_at      TIMESTAMPTZ,
    completed_at    TIMESTAMPTZ,
    worker_id       TEXT,
    result          JSONB
);

-- "All FAILED jobs in the last hour" — used by ops dashboard and DLQ queries
CREATE INDEX idx_ingestion_jobs_status_enqueued
    ON ingestion_jobs (status, enqueued_at DESC);

-- "All jobs for a given table, by status" — used by worker assignment and audit reads
CREATE INDEX idx_ingestion_jobs_table_status
    ON ingestion_jobs (target_table, status);
```

---

## Layer 6 — Caching Strategy

### What gets cached in Redis

**Schema snapshot cache** — `schema_cache:{table_name}`

- Written by `inspector_node.py` after querying `information_schema`
- Read by `semantic_node.py` (Layer 3 graph hints) before querying primary
- Invalidated by `execution_node.py` after a DDL commit
- TTL: 30 seconds (reduced from 5 minutes — schema data staleness is a correctness problem, not a performance inconvenience)
- Value: JSON-serialized `{column_name: pg_type}` dict

**Scope contract — critical:** The schema cache is read **only in `semantic_node.py`** (pre-DDL, for cross-table relationship hints). It is **never used in `insert_builder.py`** or anywhere in INSERT construction. The `insert_builder.py` contract (from `AGENT_NEW.md`) requires a live re-query of `information_schema.columns` after every DDL commit — this must never be bypassed by the cache. A cache miss is always safe — it falls back to a primary read.

**Why this matters:** `execution_node.py` re-queries `information_schema` after DDL commits to build the INSERT column list. If the cache were consulted here instead, a DDL commit that added a column would produce an INSERT missing that column — a silent correctness failure. The cache is a read-optimisation for the semantic layer only.

**Why this matters:** Without caching, every semantic node query hits the primary for schema data that rarely changes. Under heavy traffic (multiple workers running concurrently), this becomes a hot read path.

**Cache-aside pattern:** Read from cache first → on miss, read from primary and populate cache → on DDL commit, invalidate.

### What does NOT get cached

- `vector_drift_memory` queries — cosine similarity search results are context-dependent, caching would serve stale RAG examples
- `dlq_ingestion_failures` — always fresh reads needed for retry decisions
- `ingestion_jobs` status — Redis is already the hot store; Postgres write is the durable backup

---

## Layer 7 — Resilience Patterns

### Circuit Breaker — LLM Providers

**`app/resilience/circuit_breaker.py`**

State machine per provider (`groq`, `gemini_llm`, `gemini_embedding`):

```
CLOSED (normal)
  → on 5 consecutive failures within 60s → OPEN

OPEN (fast-fail)
  → all calls return CircuitOpenError immediately
  → after 30s cooldown → HALF_OPEN

HALF_OPEN (probe)
  → allow 1 call through
  → on success → CLOSED
  → on failure → OPEN again
```

**State stored in Redis:** `circuit:{provider}:state`, `circuit:{provider}:failure_count`

**Behavior when circuit OPEN:**
- LLM path: DDL node skips LLM, routes `NEW_NESTED` and `TYPE_CONFLICT` directly to DLQ with `terminal_reason: LLM_CIRCUIT_OPEN`
- Embedding path: SemanticAgent returns empty RAG context, `embedding_model_used: "circuit_open"`

### Primary Connectivity Guard

**`app/resilience/connectivity_guard.py`**

Before any graph execution:
1. `SELECT 1` against primary with 2s timeout
2. On failure → do not execute graph → set job status `PENDING` → job re-queued after 30s
3. Log partition event with timestamp

**What this enforces:** No graph execution against an unreachable primary. It does not prevent DDL races between workers — that is handled by consistent hashing (see Distributed DDL Serialization section).

**CP trade:** Availability is sacrificed (job waits) when the primary is unreachable. Schema migrations never execute blind.

### Worker Crash Recovery

If a worker dies mid-job:
- Redis Stream PEL holds the unclaimed message
- `worker_manager.py` reclaims PEL entries older than 60s and re-queues them
- Job status transitions: `RUNNING → PENDING` on reclaim
- Max reclaim attempts: 3 (after that → `CRASHED` status, manual intervention)

### Retry with Exponential Backoff

For transient errors (network blips, DB timeouts — not business logic failures):
- `app/resilience/retry.py` — decorator with configurable base delay, max retries, jitter
- Applied to: DB connection pool acquisition, Redis commands, embedding API calls
- Not applied to: LLM DDL generation (circuit breaker handles that)

---

## Layer 8 — Observability

### OpenTelemetry — Distributed Tracing

**`app/observability/tracing.py`**

- One trace per webhook request — trace ID propagated through job queue into worker
- One span per LangGraph node — span name: `agent.{node_name}`
- Span attributes per node:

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

**Exporter (local):** `ConsoleSpanExporter` — spans printed to stdout as structured JSON. No additional container required. The instrumentation code is identical regardless of exporter target.

**Production note:** Swap `ConsoleSpanExporter` for `OTLPSpanExporter` pointing at a Jaeger, Grafana Tempo, or any OTLP-compatible backend. One line change in `tracing.py` — no node instrumentation changes needed.

### Prometheus Metrics

**`app/observability/metrics.py`**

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
| `cache_hits_total` | Counter | `cache_key_type` |
| `cache_misses_total` | Counter | `cache_key_type` |
| `replica_lag_seconds` | Gauge | — |

**Scrape endpoint:** `GET /metrics` (Prometheus format)

### Grafana Dashboard

Three panels:

**Panel 1 — Ingestion Pipeline Health**
- Request rate (req/s) by source
- Queue depth over time
- Worker utilization (active / total)
- P50 / P95 / P99 ingestion latency

**Panel 2 — Schema Drift Activity**
- Drift type breakdown (pie: NO_DRIFT / NEW_SCALAR / NEW_NESTED / TYPE_WIDENING / TYPE_CONFLICT)
- Tables with most drift activity (bar)
- DLQ rate over time
- Healing success rate

**Panel 3 — Resilience State**
- Circuit breaker state per provider (Groq / Gemini LLM / Gemini Embedding)
- LLM call duration P95
- Rate limit rejections (429s) by source
- CP guard partition events

---

## Layer 9 — CQRS Read Layer

### Separation

| Operation | Connection | Endpoint |
|---|---|---|
| All graph node DB reads | Primary pool | Internal (no HTTP) |
| All graph node DB writes | Primary pool | Internal (no HTTP) |
| `GET /schema/{table}/history` | Replica pool | Public API |
| `GET /schema/{table}/columns` | Replica pool | Public API |
| `GET /dlq` | Replica pool | Public API |
| `GET /dlq/{id}` | Replica pool | Public API |
| `GET /jobs/{job_id}` | Redis first, replica fallback | Public API |
| `GET /metrics/drift-summary` | Replica pool | Public API |

### New Read Router

**`app/routers/read_api.py`**

All endpoints use `replica_pool`. All responses include `X-Data-Source: replica` header and `X-Replica-Lag-Ms` header so callers know they are reading an eventually-consistent view.

---

## New Module Breakdown

```
app/
├── ingestion/
│   ├── __init__.py
│   ├── source_router.py          ← Reads X-Source-ID, dispatches to adapter
│   ├── schema_normalizer.py      ← Validates NormalizedPayload structure
│   └── adapters/
│       ├── __init__.py
│       ├── base_adapter.py       ← abstract SourceAdapter interface (normalize → NormalizedPayload)
│       ├── flat_json_adapter.py  ← FULLY IMPLEMENTED: pass-through, target_table from body
│       ├── nested_json_adapter.py← interface defined, not implemented (see base_adapter.py)
│       └── key_value_adapter.py  ← interface defined, not implemented (see base_adapter.py)
│
├── gateway/
│   ├── __init__.py
│   ├── idempotency.py            ← SHA-256 dedup via Redis
│   ├── rate_limiter.py           ← Token bucket per source_id via Redis
│   └── backpressure.py           ← Queue depth guard, 503 response
│
├── workers/
│   ├── __init__.py
│   ├── graph_worker.py           ← Claims job from Redis Stream, runs graph
│   └── worker_manager.py         ← Spawns N workers, restarts crashed ones
│
├── resilience/
│   ├── __init__.py
│   ├── circuit_breaker.py        ← CLOSED/OPEN/HALF_OPEN state machine (Redis-backed)
│   ├── connectivity_guard.py     ← SELECT 1 liveness check before graph entry (not a CP guarantee alone)
│   └── retry.py                  ← Exponential backoff decorator
│
├── observability/
│   ├── __init__.py
│   ├── tracing.py                ← OpenTelemetry setup, span helpers
│   └── metrics.py                ← Prometheus counter/histogram/gauge definitions
│
├── cache/
│   ├── __init__.py
│   └── schema_cache.py           ← Cache-aside for schema snapshots (Redis)
│
├── routers/
│   ├── dashboard.py              ← existing
│   ├── read_api.py               ← NEW: all CQRS read endpoints (replica pool)
│   └── jobs_api.py               ← NEW: job status / result polling endpoints
│
└── db/
    ├── connection.py             ← extended: primary_pool + replica_pool
    └── metadata_tables.py        ← extended: ingestion_jobs table DDL
```

---

## Updated Docker Compose Topology

```
Services:
  db_primary      PostgreSQL 16 + pgvector   port 5432   write primary + read pool source
  # db_replica    PostgreSQL 16              port 5433   PRODUCTION ONLY — async streaming replica
  #               Requires: wal_level=replica, max_wal_senders=3 on primary
  #               Requires: recovery.conf / primary_conninfo on replica
  #               Requires: dedicated replicator role in pg_hba.conf
  #               replica_pool DSN swap in app/db/connection.py is the only app change needed
  redis           Redis 7                    port 6379   cache + queue + state
  app             FastAPI + workers          port 8000   application
  prometheus      Prometheus                 port 9090   metrics scrape
  grafana         Grafana                    port 3000   dashboards

Networks:
  backend         db_primary, redis, app (internal)
  observability   app, prometheus, grafana (internal)

Volumes:
  pg_primary_data
  redis_data
  prometheus_data
  grafana_data
```

---

## CAP Theorem Position

**This system is CP — Consistent + Partition Tolerant.**

| Scenario | System Behaviour | Justification |
|---|---|---|
| Primary DB unreachable | Job queued as PENDING, graph does not execute | Connectivity guard fires — schema state must be authoritative before migration |
| Replica unreachable | Read endpoints return 503 | Dashboard reads refused rather than served stale |
| Redis unreachable | Rate limiter bypassed (fail open), idempotency skipped, circuit breaker state lost | Redis is not on the critical write path; schema writes still go to primary |
| LLM provider unreachable | Circuit breaker OPEN, affected jobs DLQ'd | Availability of LLM path sacrificed; system continues for rule-based paths |
| Partial network partition | Connectivity guard detects unreachable primary → jobs queue; consistent hashing prevents concurrent DDL on same table across workers | No split-brain schema migrations |

**Availability is explicitly sacrificed for schema consistency.** A schema migration that executes against a stale or uncertain schema view is worse than a delayed ingestion. This is a defensible CP choice for a schema migration system.

---

## Implementation Phases

### Phase 1 — Infrastructure Setup (Week 1)
- [ ] Add `redis`, `prometheus`, `grafana` to Docker Compose
- [ ] Configure PostgreSQL streaming replication (primary → replica)
- [ ] Extend `app/db/connection.py` with `primary_pool` and `replica_pool`
- [ ] Add `ingestion_jobs` table + indexes to `metadata_tables.py`
- [ ] Basic Redis connectivity via `redis.asyncio`

### Phase 2 — Ingestion & Gateway Layer (Week 1–2)
- [ ] `app/ingestion/source_router.py`
- [ ] `app/ingestion/adapters/base_adapter.py` — abstract interface
- [ ] `app/ingestion/adapters/flat_json_adapter.py` — full implementation
- [ ] `app/ingestion/adapters/nested_json_adapter.py` — stub with interface + docstring
- [ ] `app/ingestion/adapters/key_value_adapter.py` — stub with interface + docstring
- [ ] `app/ingestion/schema_normalizer.py`
- [ ] `app/gateway/idempotency.py`
- [ ] `app/gateway/rate_limiter.py`
- [ ] `app/gateway/backpressure.py`
- [ ] Update `app/main.py` webhook route to use new layers
- [ ] `POST /ingest` returns 202 + `job_id`

### Phase 3 — Async Worker Queue (Week 2)
- [ ] `app/workers/graph_worker.py`
- [ ] `app/workers/worker_manager.py` — consistent hashing assignment + worker spawn
- [ ] Redis Streams consumer group setup with per-worker `worker_id` filtering
- [ ] `GET /jobs/{job_id}` and `GET /jobs/{job_id}/result` endpoints
- [ ] Worker crash recovery (PEL reclaim → restart crashed worker first, then reclaim)

### Phase 4 — Resilience Layer (Week 2–3)
- [ ] `app/resilience/circuit_breaker.py` (Redis-backed state)
- [ ] `app/resilience/connectivity_guard.py`
- [ ] `app/resilience/retry.py`
- [ ] Update `app/graph/state.py` — add `source_id`, `job_id`, `db_reachable` fields; promote `terminal_status` to `TerminalStatus` Literal
- [ ] Update `app/graph/nodes/memory_node.py` — add `DB_UNAVAILABLE` branch
- [ ] Wire circuit breaker into `llm_agent.py` and `embeddings.py`
- [ ] Wire connectivity guard as `connectivity_guard_node` into LangGraph supervisor

### Phase 5 — Caching Layer (Week 3)
- [ ] `app/cache/schema_cache.py`
- [ ] Wire cache-aside into `inspector_node.py` (write) and `semantic_node.py` (read)
- [ ] Wire cache invalidation into `execution_node.py`

### Phase 6 — CQRS Read Layer (Week 3)
- [ ] `app/routers/read_api.py` using `replica_pool`
- [ ] All read endpoints with `X-Data-Source` and `X-Replica-Lag-Ms` headers
- [ ] Replica lag monitoring query

### Phase 7 — Observability (Week 3–4)
- [ ] `app/observability/tracing.py` — OTel setup, `ConsoleSpanExporter` locally, production note for OTLP swap
- [ ] `app/observability/metrics.py` — Prometheus metrics
- [ ] Instrument all 7 graph nodes + new layers with spans and metrics
- [ ] `GET /metrics` endpoint
- [ ] Grafana dashboard JSON (3 panels)
- [ ] Verify spans appear in stdout during local test run

### Phase 8 — Integration & Stress Test (Week 4)
- [ ] Update `AGENT_NEW.md` and `HANDOFF.md` with new architecture
- [ ] Re-run stress test (all 50 payloads) against new stack
- [ ] Verify: 3-source ingestion, queue worker distribution, circuit breaker triggering, replica reads, Grafana panels live

---

## What This Demonstrates (Interview Signal Map)

| Pattern | Where in this system | FAANG interview relevance |
|---|---|---|
| Async job queue | Redis Streams + worker pool | Decoupling, throughput, reliability |
| Load balancing | Consistent hashing → fixed worker per table, pull-based within worker | Horizontal scaling, DDL serialization preserved |
| Distributed DDL serialization | Consistent hashing of target_table to worker index | Correctness under concurrency, replaces process-local FCFS lock |
| CAP theorem (CP) | Connectivity guard (liveness) + consistent hashing (DDL serialization) | Explicit consistency/availability tradeoff |
| Async replication | Read-only pool on primary (production: streaming replica) | Read scaling, eventual consistency understanding |
| CQRS | Read endpoints on replica, writes on primary | Read/write separation, scalability |
| Caching (cache-aside) | Redis schema cache with invalidation | Hot path optimization, cache coherence |
| Idempotency | DDL dedup (drift fingerprint) + client-supplied retry key | Exactly-once semantics, duplicate handling, ETL correctness |
| Rate limiting | Token bucket per source in Redis | Traffic shaping, producer protection |
| Backpressure | Queue depth 503 guard | System health, consumer protection |
| Circuit breaker | CLOSED/OPEN/HALF_OPEN on LLM/embedding | Cascade failure prevention, fast-fail |
| Exponential backoff | Transient error retry decorator | Reliability, thundering herd prevention |
| Distributed tracing | OpenTelemetry spans per agent node (stdout locally, OTLP in production) | Observability, root cause analysis |
| Metrics + alerting | Prometheus + Grafana | Golden signals, SLO/SLA awareness |
| Multi-source ingestion | Source router + adapters | Schema heterogeneity, extensibility |
| Schema normalization | Per-source adapters | Data contract enforcement |
| Worker crash recovery | PEL reclaim, max reclaim limit | Fault tolerance, no data loss |
| DLQ | Existing, extended with new failure modes | Data durability, zero payload loss |
| Structured logging | JSON logs with trace_id per request | Debuggability in distributed systems |

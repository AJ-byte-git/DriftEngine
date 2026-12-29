# Extended System Design Plan
## Autonomous Schema Drift & ETL Migration Engine — Advanced Architecture

> This document is the confirmed scope for advancing the system to FAANG/Netflix/Uber-level
> system design. All decisions below are locked in. Implementation follows this plan exactly.
> Do not deviate without updating this document first.

---

## Table of Contents

- [Architecture Overview](#architecture-overview)
- [Decision Log](#decision-log)
- [Amendments (2026-11-08)](#amendments-2026-11-08)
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
│                                202 Accepted + job_id (from Phase 3)    │
└────────────────────────────────────────────────────────────────────────┘
                                                             │
┌────────────────────────────────────────────────────────────▼───────────┐
│  QUEUE LAYER (Redis Streams)                                            │
│                                                                         │
│  ┌──────────────────────────────────────────────────────────────────┐  │
│  │  Redis Streams: ingestion_jobs:{worker_id}  (one per worker)     │  │
│  │  Own consumer group per stream; enqueue picks stream by hash     │  │
│  │                                                                  │  │
│  │  Worker 0 │ Worker 1 │ Worker 2 │ ... │ Worker N-1 (`worker` svc)│  │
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
| 8 | API response model | Async job (202 + polling) from **Phase 3**; `POST /ingest/sync` kept permanently for dev/demo | Blocking on 30–45s LLM calls is not acceptable; job pattern decouples ingestion from execution. Phase 2 keeps `/ingest` synchronous (see Amendment A1) |
| 9 | Distributed DDL serialization | Consistent hashing of `target_table` to a fixed worker, one Redis stream per worker | Preserves existing per-table asyncio.Lock FCFS guarantee across worker pool without TTL/heartbeat complexity of Redis SETNX; per-worker streams because `XREADGROUP` cannot filter by field (see Amendment A3) |

---

## Amendments (2026-11-08)

> These amendments were agreed after the original plan and design review. Where an amendment conflicts with text
> elsewhere in this document, **the amendment wins** and the affected section has been edited
> inline to match. `docs/extended-features/design-review.md` is a historical record and is not
> updated.

**A1 — Async ingest boundary.**
`POST /ingest` returns `202` + `job_id` **only from Phase 3**. Until then (Phase 2) it keeps today's
synchronous behaviour. `POST /ingest/sync` is retained permanently for dev and demo, with today's
response shape including the `trace_*` fields. The worker stores the same `trace_*` serialisation
inside the job result (`job:{id}:result` and `ingestion_jobs.result`).

**A2 — Jobs API additions.**
Add `GET /jobs` — a paginated list filterable by `status` and `target_table` (Layer 9 table, Phase 6).
Workers run the graph via `compiled.astream()` and write `current_node` plus per-node progress to
Redis (`job:{id}:progress`). `GET /jobs/{job_id}` returns `current_node`.

**A3 — Per-worker streams.**
`XREADGROUP` cannot filter by a field, so there is **one stream per worker**,
`ingestion_jobs:{worker_id}`, each with its own consumer group. The enqueue step picks the stream by
consistent hash of `target_table`. PEL reclaim stays within the same stream.

**A4 — Worker topology.**
A separate `worker` compose service (same image as `app`) runs `worker_manager` with `WORKER_COUNT`
asyncio tasks. The `app` service only enqueues.

**A5 — Queue depth.**
`queue_depth` is derived from the worker streams, not counted. The `INCR`/`DECR` counter is removed
(Backpressure guard, Redis key table). *The formula was refined in A11 (`lag + pending`, not `XLEN + XPENDING`).*

**A6 — `DB_UNAVAILABLE` flow.**
`connectivity_guard_node` → END directly, so `memory_node` is skipped. The worker sees
`terminal_status == "DB_UNAVAILABLE"`, sets the job back to `PENDING`, and re-queues it after 30s.
After 3 attempts the job becomes `CRASHED`. The `memory_node` `DB_UNAVAILABLE` branch stays as a
defensive no-op.

**A7 — Test infrastructure.**
Redis-dependent tests use the real `driftengine` Redis container (host port 6380) on a dedicated DB
index (15), flushed per test. No Redis mocks, no fakeredis.

**A8 — Phase 1 checklist.**
"Configure PostgreSQL streaming replication" is replaced by "Commented-out `db_replica` service block
(documentation only)". The `GraphState` and `memory_node` items move from Phase 4 into Phase 1.
Phase 4 keeps `connectivity_guard_node` wiring.

**A9 — Ports and naming.**
Compose project name is `driftengine` (pinned via top-level `name:` in `docker-compose.yml`).
Host ports: Postgres **5433**, Redis **6380**, app 8000, Prometheus 9090, Grafana **3001** (container port 3000; host 3000 is used by a foreign process). Container-internal
addresses are unchanged (`db:5432`, `redis:6379`). Ports 5432 and 6379 on the host belong to unrelated
containers and must never be targeted.

**A10 — References.**
Every reference to the legacy agent-rules file is replaced by `docs/architecture/agent-guide.md`.

**A11 — Queue depth (2026-11-25).**
Supersedes the formula in A5: `queue_depth = Σ (lag + pending)` over the worker streams, read from `XINFO GROUPS` for the
`drift-workers` group. `XLEN + XPENDING` double-counts every delivered-but-not-yet-deleted entry. Stream and group names live
in `app/queue/streams.py`.

**A12 — Phase 3 as built (2026-12-24).**
- *Names.* Streams are `ingestion_jobs:worker-{i}`, all with consumer group `drift-workers`, created with
  `XGROUP CREATE … MKSTREAM`. The app and the worker must use the same `WORKER_COUNT`; drain the queue before changing it,
  because a new value maps tables to different streams.
- *Bounded streams.* ACK is `XACK` + `XDEL` in one transaction, so a stream holds only queued and running jobs. There is no
  `MAXLEN`, which could drop a job nobody has processed.
- *`DB_UNAVAILABLE` re-queue.* One Lua script ACKs the entry and adds the job to a sorted set, `ingestion_jobs:worker-{i}:delayed`,
  due 30s later; the worker moves due jobs back to its stream. The job is always in one of the two, and the worker keeps
  processing other jobs. Delayed jobs are not in `lag + pending`; they are reported separately and count towards
  `MAX_QUEUE_DEPTH`, so an outage cannot make admission unbounded.
- *PEL reclaim* is done by the worker itself, between jobs, and the job runs in place (no re-queue, status stays `RUNNING`).
  A running job refreshes its entry every 15s (`XCLAIM … JUSTID`), so it is never reclaimed however long an LLM call takes.
  A job may be reclaimed 3 times; the next time it is `CRASHED`.
- *Stream lease.* `ingestion_jobs:worker-{i}:lease` allows one consuming process per stream. A second worker process waits.
- *No second run after an outcome.* The worker saves a checkpoint as soon as the graph has an outcome, before `memory_node`.
  A reclaimed job that has a terminal result or a checkpoint only gets its bookkeeping finished.
  The window between the commit of the row and the checkpoint is closed by A13.
- *Enqueue does not fail open.* If Redis does not confirm the job, both ingest routes return 503 with the `job_id`.
- *Unhandled graph exception* → `CRASHED` at once, not re-run: its writes are unknown.
- *Idempotency* records hold the `job_id`, not a response; see Layer 2, Part B.

**A13 — Phase 8 as built (2026-12-28).**
- *At most one stored payload per job.* The row INSERT, or the DLQ row, commits together with a row in the new system table
  `ingestion_job_writes` (`job_id` primary key, `app/db/job_writes.py`). A job that is run again finds it and is finished from
  it, without `trace_*` sections and without a memory record.
- *Refused proposals.* A proposal that fails validation ends the job in `DLQ` (`VALIDATION_REJECTED`, or `TYPE_CONFLICT`). No node
  sets `terminal_status = PENDING_REVIEW` any more; it remains the status of a proposal in `schema_migration_log`.
- *Review.* Approving a type change runs it, in one transaction with the log row, after a check against the live schema.
- *Exact values.* JSON numbers that a float would round or cannot hold, NUL characters and lone surrogates → 422, in all three
  source formats. A long number sent as a string keeps every digit.
- *Access.* Compose publishes every port on 127.0.0.1 only. The API answers only to `ALLOWED_HOSTS` (400 otherwise), and
  `POST /dashboard/analysis` accepts only `application/json` (415 otherwise).
- *`GET /jobs`* returns `result: null` for each job; fetch it with `GET /jobs/{job_id}`.
- *Provider time limits.* `LLM_TIMEOUT_S` (45 s per provider, retries included) and `EMBEDDING_TIMEOUT_S` (10 s per attempt). The stress
  test met a Gemini call that did not answer; the SDK would have waited 10 minutes, and the breaker does not see a hang.
- *Alert.* `DeadLetterWriteFailed` in `infra/prometheus/alerts.yml`. No Alertmanager, and Prometheus has never been run.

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

**CP guarantee enforced here:** `connectivity_guard_node` checks DB reachability before any graph execution begins. If primary is unreachable, the graph ends with `DB_UNAVAILABLE`; the worker sets the job back to `PENDING` and re-queues it after 30s (max 3 attempts, then `CRASHED`) — never executes with stale schema.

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
| `idempotency:ddl:{sha256(source_id, target_table, drift_fingerprint)}` | DDL dedup — cached `DDLProposal` list, written after the DDL commits | 1 hour (`IDEMPOTENCY_DDL_TTL_S`) |
| `idempotency:req:{source_id}:{client_supplied_key}` | Request retry dedup — client-supplied `X-Idempotency-Key`, **scoped per source**. Holds an `in_flight` marker, then the `job_id` | 5 min while in flight (`IDEMPOTENCY_INFLIGHT_TTL_S`), 24 hours once enqueued (`IDEMPOTENCY_REQ_TTL_S`) |
| `ratelimit:{source_id}:m:{epoch_minute}` | Fixed-window counter, 100 requests / minute per source | `EXPIREAT` the end of that minute |
| `ratelimit:{source_id}:b:{epoch_10s_bucket}` | Fixed-window counter, 20 requests / 10 s burst per source | `EXPIREAT` the end of that 10 s bucket |
| `ingestion_jobs:worker-{i}` | Redis Stream — one per worker, consumer group `drift-workers` | No TTL (entries deleted on ACK) |
| `ingestion_jobs:worker-{i}:delayed` | Sorted set of jobs waiting for their `DB_UNAVAILABLE` retry, score = due time | No TTL |
| `ingestion_jobs:worker-{i}:lease` | Owner token of the process consuming the stream | 45 seconds, renewed while alive |
| `job:{job_id}:status` | Job state (PENDING/RUNNING/SUCCESS/FAILED/CRASHED) | 48 hours (`JOB_TTL_S`) |
| `job:{job_id}:meta` | Hash: source, table, timestamps, worker, attempt | 48 hours |
| `job:{job_id}:checkpoint` | Outcome saved before `memory_node`; deleted when the job finishes | 48 hours |
| `job:{job_id}:progress` | `current_node` + per-node progress, written by the worker while streaming the graph | 48 hours |
| `job:{job_id}:result` | Final job result payload (includes the `trace_*` fields) | 48 hours |
| `schema_cache:{table_name}` | Hot schema snapshot (column name → PG type) | 30 seconds |
| `circuit:{provider}:state` | Circuit breaker state (CLOSED/OPEN/HALF_OPEN) | No TTL (managed) |
| `circuit:{provider}:failure_count` | Failure counter for circuit breaker | 60 second window |
| `circuit:{provider}:opened_at` | Redis-clock epoch seconds of the last trip to OPEN (drives the lazy OPEN → HALF_OPEN check) | No TTL (deleted on CLOSE) |
| `circuit:{provider}:probe_lock` | HALF_OPEN single-probe lock (`SET NX PX`) | 60 seconds (safety expiry; deleted when the probe ends) |

> There is no `queue_depth` key. Queue depth is derived on demand as `lag + pending` per worker stream from `XINFO GROUPS` (Amendments A5, A11).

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
- `nested_json_adapter.py` — implemented: `{"meta": {"table": ...}, "data": {...}}`; other keys in `meta` are ignored
- `key_value_adapter.py` — implemented: `{"table": ..., "fields": [{"key", "value", "type"}]}`; `type` is optional (`string`, `integer`, `float`, `boolean`) and converts only when exact

**`app/ingestion/schema_normalizer.py`**
- After adapter runs, validates that the normalized payload has `target_table` (string) and `payload` (dict), and validates and lower-cases the table name and the top-level keys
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

`source_id` precedence: `X-Source-ID` header → `source_id` in the body → `"default"`; it must be 1–64 characters of `[A-Za-z0-9_.-]` (HTTP 400 otherwise). The adapter for a source comes from `SOURCE_ADAPTERS` (a JSON map `source_id → flat_json | nested_json | key_value`); unlisted sources use `flat_json`, which ignores top-level keys other than `table`, `payload` and `source_id`. Malformed JSON → 400; a missing or invalid `table` or `payload` (non-empty object) → 422.

**Names:** `table` and the top-level payload keys must fully match `[A-Za-z_][A-Za-z0-9_]{0,62}` and are **lower-cased** by the schema normalizer, before rate limiting, idempotency, stream assignment and the job record. They become unquoted SQL identifiers, which PostgreSQL folds to lower case. 422 for any other key (the message names it), for two keys that differ only in case, and for DriftEngine's own tables or `pg_*` names as `table`. Keys inside nested objects are data and are stored as sent.

**Content type:** both ingest routes accept only `Content-Type: application/json` (415 otherwise). Any other type, or none, can be sent by a web page on another origin without a CORS preflight.

> **Phase 2:** `POST /ingest` stays synchronous — after the gateway checks it invokes the graph in-process and returns today's response shape. **Phase 3:** `POST /ingest` instead enqueues and returns `202` + `job_id`; `POST /ingest/sync` keeps the synchronous behaviour permanently for dev and demo (Amendment A1).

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
2. DDL node computes `drift_fingerprint` from the drifting items (`NO_DRIFT` items are not schema changes and are left out)
3. `GET idempotency:ddl:{sha256}` from Redis
4. If exists → skip DDL **generation** (rule engine or LLM) and reuse the cached `DDLProposal` list. Validation and execution **still run** on it — the cache only saves generation
5. If not exists → proceed; `execution_node` writes the key **after the DDL has committed** (TTL: 1 hour)

**Scope and limits (Phase 2 evaluation):** the FCFS lock already serializes each table and, once a column exists, the inspector reports no drift, so the same drift event rarely reaches `ddl_node` twice. A hit needs the drift to *reappear* after a committed DDL — a schema reset/dropped column inside the TTL, or a second API process. The cache is deliberately **not** used for `TYPE_CONFLICT` drift, and proposals with `requires_human_review` are never stored: a shadow-column proposal is meant to be reviewed, and the shadow-column guard already stops repeats. Redis down → fail-open (no cache).

**Why not the raw payload:** `{order_id: 1, amount: 99.99}` arriving twice from an upstream retry is two legitimate records that must both be inserted. Hashing the payload and deduplicating would cause silent data loss. DDL dedup keys on the *schema change*, not the data.

**Implementation:** `app/gateway/idempotency.py` — `ddl_dedup()` function

---

#### Part B — Request Retry Deduplication (client-supplied key)

**Goal:** Allow upstream clients to safely retry a failed HTTP request without re-processing the payload. Client controls when deduplication applies.

**Mechanism:** Client sends `X-Idempotency-Key: <uuid>` header on the original request and any retries. Server caches the job result against this key.

**Flow (Phase 2, synchronous `/ingest` — superseded by Phase 3 below):**
1. Check `X-Idempotency-Key` header — if absent, skip (non-idempotent request). It must be 1–255 printable ASCII characters (HTTP 400 otherwise)
2. Atomically claim `idempotency:req:{source_id}:{key}` with `SET … NX EX 300` and an `in_flight` marker that carries the request hash (`sha256` of `source_id` + `table` + `payload`, sorted-key JSON)
3. If the key already exists:
   - `in_flight` → **409** + `Retry-After: 1` (duplicate while the first request runs)
   - `complete`, same request hash → **replay**: 200, the stored body, header `Idempotent-Replayed: true`
   - `complete`, different request hash → **422** (key reused with a different request)
4. After the graph runs, store `{state: complete, req_hash, status_code, body}` (TTL: 24 hours). `DB_UNAVAILABLE` results and 5xx are **not** stored — the marker is deleted so the client can retry. An exception or a rejection after the claim (e.g. backpressure 503) also deletes the marker
5. Redis unreachable → dedup is skipped (fail-open)

**Flow (Phase 3, as built):** the enqueue script replaces the marker with `{state: enqueued, req_hash, job_id}` (TTL 24 hours),
atomically with the job itself. `POST /ingest` and `POST /ingest/sync` share keys; a replay refers to the same job, each
route answers in its own shape, and both add `Idempotent-Replayed: true`.
- same key while the first request is still being enqueued → **409** + `Retry-After: 1`
- different request hash → **422**
- the job is `CRASHED` → the key is claimed again and a new job is created
- request rejected before the enqueue (503) → the marker is deleted

**Why client-supplied:** The server cannot know whether two identical payloads are a retry of the same business event or two separate events. Only the client knows. This matches the standard used by Stripe, Braintree, and other production APIs.

**Implementation:** `app/gateway/idempotency.py` — `request_dedup()` function

### Rate Limiting

**Algorithm:** two **fixed windows** per `source_id`, checked atomically in one Lua script (this replaces the original "token bucket" wording — the plan's own `INCR` + `EXPIREAT` flow *is* a fixed-window counter).

**Limits (configurable via env):**
- Default: 100 requests / minute per source (`RATE_LIMIT_PER_MINUTE`)
- Burst: 20 requests / 10 seconds per source (`RATE_LIMIT_BURST`, `RATE_LIMIT_BURST_WINDOW_S`)

**Flow:**
1. One Lua script reads `ratelimit:{source_id}:m:{epoch_minute}` and `ratelimit:{source_id}:b:{epoch_10s_bucket}`; the window comes from Redis `TIME`, not the host clock
2. If either counter is at its limit → return `429 Too Many Requests` with `Retry-After` = seconds until that window ends (the longer one if both are full; at least 1). A rejected request consumes no budget
3. If both are under their limit → `INCR` both, `EXPIREAT` each at its window boundary, proceed
4. Redis unreachable → request allowed (fail-open, rate-limited WARNING)

**Why fixed windows, not a token bucket:** one `INCR` per window, no read-modify-write of a (tokens, timestamp) pair, and the keys expire by themselves. The cost is the boundary effect — up to 2× the limit around a window edge — which is acceptable because the queue-depth guard below is the real protection of the system.

**Implementation:** `app/gateway/rate_limiter.py`

### Backpressure Guard

**Goal:** Prevent unbounded queue growth when workers are slower than producers.

**Mechanism:**
- `queue_depth` is **derived, not counted** (Amendment A11): for each worker stream, `XINFO GROUPS` gives the `drift-workers` group's `lag` (entries not yet delivered) and `pending` (delivered, un-ACKed); `queue_depth = Σ (lag + pending)`. `XLEN + XPENDING` (the original A5 formula) counts every delivered-but-not-yet-deleted entry twice. A missing stream or group counts 0; if `lag` is nil the stream falls back to `XLEN`. No `INCR`/`DECR` counter exists — a counter drifts on worker crash or lost ACK; stream state cannot.
- If `queue_depth > MAX_QUEUE_DEPTH` (configurable, default 500) → return `503 Service Unavailable` with `Retry-After: 30`

**This is the system saying "I am at capacity" — a hard CP-consistent backpressure signal.** Redis unreachable → fail-open. In Phase 2 nothing is enqueued yet, so the depth is 0 until Phase 3.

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
RUNNING   → worker claims job via XREADGROUP on its own stream, sets job:{id}:status = RUNNING,
            streams the graph (compiled.astream) and writes current_node to job:{id}:progress
SUCCESS   → graph completes, worker writes result, ACKs stream entry
FAILED    → graph terminal_status DLQ, worker writes result, ACKs
PENDING   → graph ended with DB_UNAVAILABLE: worker atomically ACKs, sets status back to PENDING and
            schedules the job for 30s later (attempt counter carried in the new stream entry)
CRASHED   → (a) DB_UNAVAILABLE on the 3rd attempt, or (b) worker dies and the PEL entry has been
            reclaimed 3 times (each reclaim by the same worker's stream after the 60s timeout)
```

### Endpoints

| Method | Path | Description |
|---|---|---|
| `POST /ingest` | | Phase 2: synchronous, today's response shape. **From Phase 3:** accept payload, return `{job_id, status: "PENDING"}` (202) |
| `POST /ingest/sync` | | Synchronous ingest, today's response shape incl. `trace_*` fields. Kept permanently for dev/demo (added in Phase 3 when `/ingest` flips to 202) |
| `GET /jobs/{job_id}` | | Poll job status, `current_node` and result |
| `GET /jobs/{job_id}/result` | | Full result once terminal (same `trace_*` serialisation as `/ingest/sync`) |
| `GET /jobs` | | Paginated job list, filterable by `status` and `target_table` (Phase 6, replica pool — see Layer 9) |
| `GET /queue/depth` | | Current queue depth, `lag + pending` across worker streams (A11; ops visibility) |

### Worker Pool

**`app/workers/graph_worker.py`**
- Each worker runs as an independent asyncio task, reading only its own stream `ingestion_jobs:{worker_id}`
- Claims one job at a time from its stream's consumer group
- Runs the graph via `compiled.astream(initial_state)`; after each node update it writes `current_node` and per-node progress to `job:{id}:progress`, and keeps the final state for the result
- Writes result (including the `trace_*` fields, same serialisation as `/ingest/sync`) to Redis (`job:{id}:result`) and to `ingestion_jobs` table on primary
- ACKs the stream entry on completion
- On `terminal_status == "DB_UNAVAILABLE"`: ACK, set job `PENDING`, re-queue after 30s; after 3 attempts set `CRASHED`
- On crash/timeout: PEL reclaim of the **same stream's** entries (never another worker's stream)

**`app/workers/worker_manager.py`**
- Runs in the separate `worker` compose service (same image as `app`; see Docker Compose topology). The `app` service only enqueues
- Spawns N workers on startup as asyncio tasks (configurable via `WORKER_COUNT` env var, default 4) and creates each worker's stream + consumer group
- Health-checks each worker coroutine
- Restarts crashed workers

### Load Balancing at Queue Layer

Load is distributed by **consistent hashing at enqueue time**, not by consumer-group round-robin: the enqueue step hashes `target_table` to a worker index and `XADD`s to that worker's stream (`ingestion_jobs:{worker_id}`). Each worker then pulls from its own stream (pull-based within the worker). Round-robin across a shared stream is deliberately not used — it would break per-table DDL serialization (see next section). No external load balancer needed at this layer.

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
# app/queue/streams.py — shared by the app and the worker
def assign_worker(target_table: str, worker_count: int) -> int:
    # Consistent hash: table name → worker index
    return int(hashlib.md5(target_table.encode()).hexdigest(), 16) % worker_count

# When enqueuing a job, pick the destination stream by consistent hash:
worker_id = assign_worker(target_table, WORKER_COUNT)
await redis.xadd(worker_stream_name(worker_id), {"job_id": ..., "target_table": ..., "attempt": 1})

# Each worker reads ONLY its own stream, with that stream's own consumer group:
# XREADGROUP GROUP drift-workers worker-{i} STREAMS ingestion_jobs:worker-{i} >
```

**Why one stream per worker:** `XREADGROUP` cannot filter entries by a field value — a single shared stream with a `worker_id` field would deliver entries to whichever consumer asked next, silently breaking table ownership. Physical separation (one stream, one consumer group, one consumer per worker) makes the ownership contract structural rather than conventional.

**Worker startup:** `worker_manager.py` (in the `worker` compose service) spawns `WORKER_COUNT` workers (default 4). Each worker is assigned an index (0, 1, 2, 3), creates/attaches to its stream `ingestion_jobs:worker-{index}` and consumer group, and reads nothing else.

**Behaviour on worker crash:** PEL reclaim (`XAUTOCLAIM`) is performed **within the same stream** — a job is never moved to another worker's stream. `worker_manager.py` restarts the crashed worker before reclaiming its PEL entries, ensuring the table ownership contract is maintained during recovery.

**Tradeoff acknowledged:** If one table receives a disproportionate share of traffic (hot table), its assigned worker becomes a bottleneck. This is acceptable at this scale — the system is designed for schema migration workloads where DDL events are rare, not for high-frequency OLTP throughput. For a hot-table scenario at production scale, the upgrade path is sharding by `(target_table, payload_hash)` range — documented as a future improvement, not implemented here.

### Impact on Existing FCFS Module

`app/queue/fcfs.py` — **no changes required.** The per-table `asyncio.Lock` continues to operate exactly as before, now correctly scoped to a single worker process. The distributed serialization layer (consistent hashing) ensures no two workers ever contend on the same table.

---

## Layer 4 — LangGraph Graph Engine (existing, extended)

Existing 7-node graph is preserved exactly. Extensions:

### Changes to existing nodes

- Every node function wraps its logic in an OpenTelemetry span
- `connectivity_guard_node.py` — **new** graph entry node (runs before `inspector`); on an unreachable primary the graph goes straight to END with `DB_UNAVAILABLE` (see GraphState Extensions)
- `semantic_node.py` — schema cache read from Redis before querying primary (pre-DDL only)
- `execution_node.py` — schema cache invalidated after successful DDL commit
- `memory_node.py` — handles `"DB_UNAVAILABLE"` terminal status as a defensive no-op (see GraphState Extensions below)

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

In the normal flow `memory_node` is **never reached** with `DB_UNAVAILABLE`: `connectivity_guard_node` routes directly to END (Amendment A6). This branch is a defensive no-op that guarantees a mis-wired graph can never write to an unreachable primary. When `terminal_status == "DB_UNAVAILABLE"`, MemoryAgent must:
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
    # Supervisor routes DB_UNAVAILABLE directly to END — memory_node is skipped
```

**Worker handling of `DB_UNAVAILABLE`:** the graph ends with `terminal_status == "DB_UNAVAILABLE"`. `graph_worker.py` ACKs the stream entry, sets the job back to `PENDING`, and re-queues it (new entry on the same worker stream, `attempt` incremented) after 30s. After 3 attempts the job becomes `CRASHED`. No DDL, INSERT or memory write has occurred on any of these attempts.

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

**Scope contract — critical:** The schema cache is read **only in `semantic_node.py`** (pre-DDL, for cross-table relationship hints). It is **never used in `insert_builder.py`** or anywhere in INSERT construction. The `insert_builder.py` contract (from `docs/architecture/agent-guide.md`) requires a live re-query of `information_schema.columns` after every DDL commit — this must never be bypassed by the cache. A cache miss is always safe — it falls back to a primary read.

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

**State stored in Redis:** `circuit:{provider}:state`, `circuit:{provider}:failure_count`, plus `circuit:{provider}:opened_at` and `circuit:{provider}:probe_lock` (see the Redis key table). A missing `state` key means CLOSED. Every transition runs in one Lua script using the Redis clock, so concurrent workers agree on the state. OPEN → HALF_OPEN is computed lazily on the next call; there is no background task. In HALF_OPEN exactly one caller wins `SET probe_lock NX` and probes; the others fail fast. A success in CLOSED resets the failure count. Thresholds are settings: `CIRCUIT_FAILURE_THRESHOLD=5`, `CIRCUIT_WINDOW_S=60`, `CIRCUIT_COOLDOWN_S=30`.

**What counts as a failure (Phase 4 decision):** any exception from the provider call except `CircuitOpenError`: timeouts, connection errors, 5xx, 429, exhausted internal retries, 4xx caused by the request, **and authentication errors (401/403, invalid or missing API key)**. Auth errors count because a bad key is a persistent, provider-wide failure. Counting it lets the breaker open and fail fast (DLQ `LLM_CIRCUIT_OPEN`, `embedding_model_used: "circuit_open"`) instead of sending every request to a provider that will reject it. Cancellation is not a failure. An empty LLM response counts as a provider success.

**Fail-open:** if Redis is unreachable, every breaker behaves as CLOSED, logs a rate-limited WARNING and never raises (CAP table).

**Behavior when circuit OPEN:**
- LLM path: DDL node skips LLM, routes `NEW_NESTED` and `TYPE_CONFLICT` directly to DLQ with `terminal_reason: LLM_CIRCUIT_OPEN`. "Directly" is enforced by `route_after_ddl`: a DDL-level DLQ goes to memory, skipping validation, execution and healing, and ddl_node writes one `dlq_ingestion_failures` row. Groq OPEN alone → straight to the Gemini fallback. `LLMCircuitOpenError` is raised when no provider produced output and at least one was skipped because its circuit was OPEN. When both providers were tried and failed, the old `LLM unavailable …` reason is kept.
- Embedding path: SemanticAgent returns empty RAG context, `embedding_model_used: "circuit_open"`

### Primary Connectivity Guard

**`app/resilience/connectivity_guard.py`**

Before any graph execution:
1. `SELECT 1` against primary with 2s timeout
2. On failure → do not execute graph → `connectivity_guard_node` sets `terminal_status = "DB_UNAVAILABLE"` and the graph goes directly to END (`memory_node` skipped). *As built:* the probe uses its own short-lived connection, not a pooled one, so a saturated or stale pool cannot fake an outage.
3. The worker sets the job back to `PENDING` and re-queues it after 30s; after 3 attempts the job becomes `CRASHED`
4. Log partition event with timestamp

**What this enforces:** No graph execution against an unreachable primary. It does not prevent DDL races between workers — that is handled by consistent hashing (see Distributed DDL Serialization section).

**CP trade:** Availability is sacrificed (job waits) when the primary is unreachable. Schema migrations never execute blind.

### Worker Crash Recovery

If a worker dies mid-job:
- Redis Stream PEL holds the unclaimed message
- `worker_manager.py` restarts the worker, which then reclaims PEL entries idle for 60s **from its own stream** and runs them in place (A12)
- Job status stays `RUNNING` until the reclaimed run ends
- Max reclaim attempts: 3 (after that → `CRASHED` status, manual intervention)

### Retry with Exponential Backoff

For transient errors (network blips, DB timeouts — not business logic failures):
- `app/resilience/retry.py` — decorator with configurable base delay, max retries, jitter
- Applied to: DB connection pool acquisition, Redis commands, embedding API calls
- Not applied to: LLM DDL generation (circuit breaker handles that)
- **As built (Phase 4):** full jitter (`uniform(0, min(RETRY_MAX_DELAY_S, RETRY_BASE_DELAY_S·2ⁿ⁻¹))`, defaults 0.2 s / 2.0 s, `RETRY_MAX_ATTEMPTS=3` including the first call). It works on sync and async functions and logs each retry at WARNING. It only retries a whitelist of transient exception types. It never retries `CircuitOpenError` or any 4xx, including 401/403 and 429. Applied to:
  - **acquiring** a pooled connection in `get_connection()` / `get_replica_connection()`, on connection errors only (`psycopg.OperationalError`). It is never retried on `PoolTimeout`, `PoolClosed` or `TooManyRequests`, so the worst case is one pool timeout. Both pools also use `check=AsyncConnectionPool.check_connection`;
  - the Gemini embedding call, inside the `gemini_embedding` breaker (connection, timeout, 5xx), so one logical call is at most one breaker failure.
- Never applied to DDL, INSERT, DLQ or memory writes, to circuit-breaker Redis scripts (they fail open instead), to the connectivity guard (one probe), or to `ping_redis()` (a health probe: one attempt, at most 2 s). `_call_groq` keeps its own 2-attempt loop.
- **Empty API keys:** an empty or whitespace `GROQ_API_KEY` / `GEMINI_API_KEY` makes the provider call fail immediately, with no SDK client and no network call. It counts as a breaker failure, like an auth error, and is warned once per provider per process without logging the value.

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
| `dlq_write_failures_total` | Counter | `table`, `failure_reason` |
| `cache_hits_total` | Counter | `cache_key_type` |
| `cache_misses_total` | Counter | `cache_key_type` |
| `replica_lag_seconds` | Gauge | — |

**Scrape endpoints:** `GET /metrics` on the API, and the worker process's own on port 8001 (`WORKER_METRICS_PORT`)

### Grafana Dashboard

One dashboard with three rows. Checked by tests only; Grafana has never been run.

**Row 1 — Ingestion Pipeline Health**
- Request rate (req/s) by source
- Queue depth over time
- Worker utilization (active / total)
- P50 / P95 / P99 ingestion latency

**Row 2 — Schema Drift Activity**
- Drift type breakdown (pie: NO_DRIFT / NEW_SCALAR / NEW_NESTED / TYPE_WIDENING / TYPE_CONFLICT)
- Tables with most drift activity (bar)
- DLQ rate over time
- Healing success rate

**Row 3 — Resilience State**
- Circuit breaker state per provider (Groq / Gemini LLM / Gemini Embedding)
- LLM call duration P95
- Rate limit rejections (429s) by source
- CP guard partition events
- Dead-letter writes that failed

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
| `GET /jobs/{job_id}` | Redis first (incl. `current_node`), replica fallback | Public API |
| `GET /jobs` | Replica pool (`ingestion_jobs`) — paginated, filter by `status` and `target_table` | Public API |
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
│   ├── rate_limiter.py           ← Fixed-window limiter (per minute + burst) per source_id via Redis
│   └── backpressure.py           ← Queue depth guard (lag + pending across worker streams), 503 response
│
├── workers/
│   ├── __init__.py
│   ├── graph_worker.py           ← Claims job from its own stream, runs graph via astream, writes current_node
│   └── worker_manager.py         ← Entry point of the `worker` container: spawns N workers, restarts crashed ones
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
│   └── jobs_api.py               ← NEW: GET /jobs/{id} (+ current_node), /result, GET /jobs list, /queue/depth
│
└── db/
    ├── connection.py             ← extended: primary_pool + replica_pool
    └── metadata_tables.py        ← extended: ingestion_jobs table DDL
```

---

## Updated Docker Compose Topology

Compose project name: **`driftengine`** (pinned via top-level `name: driftengine`). Containers are
`driftengine-<service>-1`; the Postgres volume is `driftengine_pgdata`. Host ports are remapped so the
stack never collides with unrelated containers on 5432 / 6379.

```
Services (host port → container port):
  db              PostgreSQL 16 + pgvector   5433 → 5432   write primary + read pool source
  # db_replica    PostgreSQL 16              5434 → 5432   COMMENTED OUT — documentation only (production async streaming replica)
  #               Requires: wal_level=replica, max_wal_senders=3 on primary
  #               Requires: recovery.conf / primary_conninfo on replica
  #               Requires: dedicated replicator role in pg_hba.conf
  #               replica_pool DSN swap in app/db/connection.py is the only app change needed
  redis           Redis 7.4 (redis:7@sha256:71da9275…58059f7, digest-pinned, local image)
                                             6380 → 6379   cache + streams + job state
  app             FastAPI (enqueues only)    8000 → 8000   HTTP API; no graph workers in this process
  worker          same image as `app`        —             runs worker_manager: WORKER_COUNT asyncio
                                                           workers, one Redis stream each
  prometheus      prom/prometheus:v3.13.5    9090 → 9090   metrics scrape (LTS line)
  grafana         grafana/grafana:12.4.15    3001 → 3000   dashboards (patch support until May 2027)

Container-internal addresses (unchanged): db:5432, redis:6379

Networks:
  backend         db, redis, app, worker (internal)
  observability   app, worker, prometheus, grafana (internal)

Volumes:
  pgdata          → driftengine_pgdata
  redis_data
  prometheus_data
  grafana_data
```

---

## CAP Theorem Position

**This system is CP — Consistent + Partition Tolerant.**

| Scenario | System Behaviour | Justification |
|---|---|---|
| Primary DB unreachable | Graph ends `DB_UNAVAILABLE`; job set back to PENDING and re-queued after 30s (3 attempts, then CRASHED); graph does not execute | Connectivity guard fires — schema state must be authoritative before migration |
| Replica unreachable | Read endpoints return 503 | Dashboard reads refused rather than served stale |
| Redis unreachable | `/ingest` and `/ingest/sync` return 503 (nothing can be enqueued); circuit breakers behave as CLOSED | A job is never accepted without being queued |
| LLM provider unreachable | Circuit breaker OPEN, affected jobs DLQ'd | Availability of LLM path sacrificed; system continues for rule-based paths |
| Partial network partition | Connectivity guard detects unreachable primary → jobs queue; consistent hashing prevents concurrent DDL on same table across workers | No split-brain schema migrations |

**Availability is explicitly sacrificed for schema consistency.** A schema migration that executes against a stale or uncertain schema view is worse than a delayed ingestion. This is a defensible CP choice for a schema migration system.

---

## Implementation Phases

> **Test infrastructure (Amendment A7):** Redis-dependent tests use the real `driftengine` Redis container (host port 6380) on a dedicated DB index (15), flushed per test. Postgres tests use the `etl_test` database on host port 5433. Never point tests at host ports 5432 / 6379.

### Phase 1 — Infrastructure Setup (Week 1)
- [x] Add `redis`, `prometheus`, `grafana` to Docker Compose (project `driftengine`; host ports 6380 / 9090 / 3001)
- [x] Commented-out `db_replica` service block (documentation only)
- [x] Extend `app/db/connection.py` with `primary_pool` and `replica_pool`
- [x] Add `ingestion_jobs` table + indexes to `metadata_tables.py`
- [x] Basic Redis connectivity via `redis.asyncio` (`REDIS_URL`, `get_redis()` helper in `app/cache/__init__.py`)
- [x] Update `app/graph/state.py` — add `source_id`, `job_id`, `db_reachable` fields; promote `terminal_status` to `TerminalStatus` Literal
- [x] Update `app/graph/nodes/memory_node.py` — add `DB_UNAVAILABLE` branch (defensive no-op)

### Phase 2 — Ingestion & Gateway Layer (Week 1–2)
- [x] `app/ingestion/source_router.py`
- [x] `app/ingestion/adapters/base_adapter.py` — abstract interface
- [x] `app/ingestion/adapters/flat_json_adapter.py` — full implementation
- [x] `app/ingestion/adapters/nested_json_adapter.py` — a stub in Phase 2, implemented later
- [x] `app/ingestion/adapters/key_value_adapter.py` — a stub in Phase 2, implemented later
- [x] `app/ingestion/schema_normalizer.py`
- [x] `app/gateway/idempotency.py`
- [x] `app/gateway/rate_limiter.py`
- [x] `app/gateway/backpressure.py`
- [x] Update `app/main.py` webhook route to use new layers
- [x] `POST /ingest` **stays synchronous** (today's response shape) — the 202 flow arrives in Phase 3
- [x] Settings, `app/queue/streams.py` (stream + group names shared with Phase 3), tests (`test_ingestion.py`, `test_gateway.py`, `test_ingest_route.py`)

### Phase 3 — Async Worker Queue (Week 2)
- [x] `app/workers/graph_worker.py`
- [x] `app/workers/worker_manager.py` — consistent hashing assignment + worker spawn
- [x] Separate `worker` compose service (same image) running `worker_manager` with `WORKER_COUNT` asyncio tasks; `app` only enqueues
- [x] One Redis stream per worker (`ingestion_jobs:{worker_id}`), each with its own consumer group; enqueue picks the stream by consistent hash
- [x] Workers run the graph via `compiled.astream()` and write `current_node` / per-node progress to `job:{id}:progress`
- [x] `queue_depth` derived as `lag + pending` across worker streams (A11; no `INCR`/`DECR` counter); `GET /queue/depth`
- [x] `GET /jobs/{job_id}` (returns `current_node`) and `GET /jobs/{job_id}/result` endpoints
- [x] `POST /ingest` → 202 + `job_id`; add `POST /ingest/sync` (today's response shape incl. `trace_*`); worker stores the same `trace_*` serialisation in the job result
- [x] `DB_UNAVAILABLE` handling: set job `PENDING`, re-queue after 30s, `CRASHED` after 3 attempts
- [x] Worker crash recovery (PEL reclaim within the same stream → restart crashed worker first, then reclaim)

### Phase 4 — Resilience Layer (Week 2–3)
- [x] `app/resilience/circuit_breaker.py` (Redis-backed state)
- [x] `app/resilience/connectivity_guard.py`
- [x] `app/resilience/retry.py`
- [x] Wire circuit breaker into `llm_agent.py` and `embeddings.py`
- [x] Wire connectivity guard as `connectivity_guard_node` into LangGraph supervisor (entry node; `DB_UNAVAILABLE` → END directly, `memory_node` skipped)
- [x] *(GraphState fields, `TerminalStatus` and the `memory_node` `DB_UNAVAILABLE` branch moved to Phase 1 — Amendment A8)*

### Phase 5 — Caching Layer (Week 3)
- [x] `app/cache/schema_cache.py` (TTL `SCHEMA_CACHE_TTL_S`, default 30 s; fails open)
- [x] Wire cache-aside into `inspector_node.py` (write, after commit) and `semantic_node.py` (read, in its `semantic_graph.py` FK lookup)
- [x] Wire cache invalidation into `execution_node.py` (also after a partial DDL failure; the inspector invalidates when it bootstraps a table)

### Phase 6 — CQRS Read Layer (Week 3)
- [x] `app/routers/read_api.py` using `replica_pool`
- [x] `GET /jobs` — paginated list from `ingestion_jobs` on `replica_pool`, filterable by `status` and `target_table`
- [x] All read endpoints with `X-Data-Source` and `X-Replica-Lag-Ms` headers
- [x] Replica lag monitoring query (not yet run against a real standby)

### Phase 7 — Observability (Week 3–4)
- [x] `app/observability/tracing.py` — OTel setup, `ConsoleSpanExporter` locally, production note for OTLP swap
- [x] `app/observability/metrics.py` — Prometheus metrics
- [x] Instrument all 8 graph nodes + new layers with spans and metrics
- [x] `GET /metrics` endpoint
- [x] Grafana dashboard JSON (3 rows; never loaded into a running Grafana)
- [ ] Verify spans appear in stdout during local test run

### Phase 8 — Integration & Stress Test (Week 4)
- [x] Update `docs/architecture/agent-guide.md` with new architecture
- [ ] Re-run stress test (all 50 payloads) against new stack — stopped at payload 30 on 2026-12-29, no LLM provider answered; the rest was skipped by decision; see `docs/testing/stress-test-results.md`
- [ ] Verify: 3-source ingestion, queue worker distribution, circuit breaker triggering, replica reads, Grafana panels live — all but Grafana verified on 2026-12-29 (reads went to the primary: there is no replica); Grafana was never run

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
| Rate limiting | Atomic fixed-window limiter (minute + burst) per source in Redis | Traffic shaping, producer protection |
| Backpressure | Queue depth 503 guard | System health, consumer protection |
| Circuit breaker | CLOSED/OPEN/HALF_OPEN on LLM/embedding | Cascade failure prevention, fast-fail |
| Exponential backoff | Transient error retry decorator | Reliability, thundering herd prevention |
| Distributed tracing | OpenTelemetry spans per agent node (stdout locally, OTLP in production) | Observability, root cause analysis |
| Metrics + alerting | Prometheus + Grafana | Golden signals, SLO/SLA awareness |
| Multi-source ingestion | Source router + adapters | Schema heterogeneity, extensibility |
| Schema normalization | Per-source adapters | Data contract enforcement |
| Worker crash recovery | PEL reclaim, max reclaim limit | Fault tolerance, no data loss |
| DLQ | Existing, extended with new failure modes | Data durability; a dead letter that cannot be written is logged, counted and alerted on |
| Structured logging | JSON logs with trace_id per request | Debuggability in distributed systems |

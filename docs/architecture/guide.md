# Architecture and Contributor Guide
## Autonomous Schema Drift & ETL Migration Engine

> How the engine is put together and which rules the code relies on. Read the [README](../../README.md)
> first: it describes what the engine does and what state the project is in.

---

## Table of Contents

- [Runtime Overview](#runtime-overview)
- [Repository Layout](#repository-layout)
- [LangGraph Graph Architecture](#langgraph-graph-architecture)
- [GraphState Contract](#graphstate-contract)
- [Agent Node Contracts](#agent-node-contracts)
  - [ConnectivityGuard Node](#connectivityguard-node)
  - [InspectorAgent Node](#inspectoragent-node)
  - [SemanticAnalysisAgent Node](#semanticanalysisagent-node)
  - [DDLAgent Node](#ddlagent-node)
  - [ValidationAgent Node](#validationagent-node)
  - [ExecutionAgent Node](#executionagent-node)
  - [HealingAgent Node](#healingagent-node)
  - [MemoryAgent Node](#memoryagent-node)
- [Concurrency](#concurrency)
- [Semantic Layer Contracts](#semantic-layer-contracts)
- [pgvector Interaction Rules](#pgvector-interaction-rules)
- [LLM Integration Rules](#llm-integration-rules)
- [Database Interaction Rules](#database-interaction-rules)
- [INSERT Construction Contract](#insert-construction-contract)
- [Error Handling Contract](#error-handling-contract)
- [Safety Invariants](#safety-invariants)
- [Changing Shared Contracts](#changing-shared-contracts)
- [Testing Expectations](#testing-expectations)
- [Prompt Engineering Guidelines](#prompt-engineering-guidelines)
- [Dependency & Environment Notes](#dependency--environment-notes)

---

## Runtime Overview

- The API (FastAPI) accepts JSON payloads and only queues them in Redis.
- A separate worker process runs each payload through a **LangGraph supervisor graph** of 8 nodes. The "agents" are the nodes of that graph.
- The graph inspects the live PostgreSQL schema, analyses drift, generates DDL, validates every proposal, executes, and retries a failed INSERT.
- Outcomes are written to pgvector and retrieved later as context.
- Groq and Gemini are called only for nested values, type conflicts and self-healing.

What has been run live, and what never has, is in [the test results](../testing/stress-test-results.md). How the extensions (gateway, queue and workers, resilience, cache, read API, observability) were designed is in [plan.md](../extended-features/plan.md).

---

## Repository Layout

```
.
├── app/
│   ├── main.py              ← FastAPI entry point: POST /ingest and /ingest/sync (enqueue only)
│   ├── config.py            ← Every setting, loaded with pydantic-settings
│   ├── ingestion/           ← Source router, name and value checks, adapters (flat_json, nested_json, key_value)
│   ├── gateway/             ← Rate limiter, idempotency, backpressure
│   ├── queue/               ← Redis stream names, enqueue and job lookup, per-table lock
│   ├── workers/             ← The only code that runs the graph (python -m app.workers.worker_manager)
│   ├── graph/               ← GraphState, supervisor.py, one wrapper per node in nodes/
│   ├── inspector/           ← information_schema queries, drift classification, column presence
│   ├── semantic/            ← Name rules, embeddings, vector store, retrieval, cross-table graph
│   ├── agent/               ← Rule engine, LLM calls, prompt templates
│   ├── validation/          ← Syntax, allowlist, schema diff, safe type changes
│   ├── execution/           ← DDL runner, INSERT builder and runner, read-back check
│   ├── healing/             ← Retry loop and dead-letter writes
│   ├── resilience/          ← Retry, circuit breakers, connectivity guard, missing-key check
│   ├── cache/               ← Redis client, schema snapshot cache
│   ├── db/                  ← Connection pools, identifier rule, job tables, system table bootstrap
│   ├── routers/             ← Dashboard, jobs and read APIs
│   ├── observability/       ← Metrics and tracing
│   └── cli/                 ← The `driftengine` command (docs/extended-features/cli-spec.md)
├── dashboard/               ← React dashboard (Vite, port 9999)
├── tests/                   ← pytest suite
├── infra/                   ← Prometheus configuration and alert rule, Grafana provisioning
├── scripts/                 ← One-time SQL for the dashboard database
├── seed_data.sql            ← Seed tables for the stress test
├── docker-compose.yml       ← db, redis, app, worker, prometheus, grafana
└── .env.example             ← Settings and their defaults
```

---

## LangGraph Graph Architecture

Defined in `app/graph/supervisor.py` using `langgraph.graph.StateGraph`.

### Node Registration Order
```
connectivity_guard → inspector → semantic → ddl → validation → execution → healing → memory
```
All 8 nodes are registered on a single `StateGraph(GraphState)`. The supervisor is implemented as conditional edges, not as a separate agent node. `connectivity_guard` is the entry node: it runs before any other node touches the database.

```
START → connectivity_guard ─┬─ DB_UNAVAILABLE ───────────────────→ END  (memory skipped)
                            └─ otherwise → inspector
inspector  → semantic | ddl | execution | memory (defensive)
semantic   → ddl
ddl        → validation | memory   (DDL-level DLQ → memory)
validation → execution | memory
execution  → memory | healing
healing    → memory | healing
memory     → END
```

### Conditional Edge Logic

The routing functions below are wired with `add_conditional_edges` in `supervisor.py` (logging and defensive branches are left out here):

**After `connectivity_guard`** (entry node):
```python
def route_after_guard(state: GraphState) -> str:
    if state["terminal_status"] == "DB_UNAVAILABLE":
        return "end"         # mapped to END — no other node runs, nothing is written
    return "inspector"       # None (normal); SUCCESS / DLQ / PENDING_REVIEW are never set
                             # by the guard and are listed explicitly → inspector
```

**After `ddl`** (a DDL-level dead letter is terminal):
```python
def route_after_ddl(state: GraphState) -> str:
    status = state["terminal_status"]
    if status is None:
        return "validation"
    if status in ("DLQ", "PENDING_REVIEW"):
        return "memory"      # LLM unavailable / LLM_CIRCUIT_OPEN / TYPE_CONFLICT pending or rejected
    if status == "DB_UNAVAILABLE":
        return "memory"      # defensive; the guard ends the graph earlier
    return "memory"          # SUCCESS is unexpected here → WARNING
```
When ddl_node dead-letters a payload, validation, execution and healing never run, so nothing is inserted. ddl_node writes the single `dlq_ingestion_failures` row itself by calling `app.healing.loop.dead_letter` (a wrapper around `write_dlq`, which is still the only place the DLQ SQL lives). `failure_reason` is `TYPE_CONFLICT` (every conflicting column already has a proposal waiting for review or rejected), `LLM_CIRCUIT_OPEN` or `LLM_UNAVAILABLE`. A first `TYPE_CONFLICT` goes through validation and is dead-lettered by execution_node, which routes to memory, or by validation_node if its proposal fails. If that row cannot be written, `terminal_reason` is prefixed `DLQ_WRITE_FAILED:` (see the HealingAgent DLQ write contract).

**After `inspector`:**
```python
def route_after_inspector(state: GraphState) -> str:
    items = state["drift_report"].drift_items
    if all(i.drift_type == DriftType.NO_DRIFT for i in items):
        return "execution"
    if any(i.drift_type in (DriftType.NEW_NESTED, DriftType.TYPE_CONFLICT) for i in items):
        return "semantic"
    return "ddl"  # only NEW_SCALAR and TYPE_WIDENING
```

**After `validation`:**
```python
def route_after_validation(state: GraphState) -> str:
    if state["validation_result"].passed:
        return "execution"
    return "memory"  # failed validation → terminal via memory
```

**After `execution`:**
```python
def route_after_execution(state: GraphState) -> str:
    if state["execution_error"] is None:
        return "memory"
    return "healing"
```

**After `healing`:**
```python
def route_after_healing(state: GraphState) -> str:
    if state["terminal_status"] is not None:
        return "memory"
    if state["heal_attempts"] >= max_retries:
        return "memory"  # exhausted → DLQ via memory
    return "healing"    # retry
```

**`semantic` always routes to `ddl`. `memory` always routes to END.**

### Graph Compilation
```python
graph = StateGraph(GraphState)
# ... add_node for each agent ...
# ... add_conditional_edges as above ...
graph.set_entry_point("connectivity_guard")
compiled = graph.compile()
```

Only `app/workers/graph_worker.py` runs the compiled graph: it calls `compiled.astream(...)` while it holds the [table lock](#concurrency).

---

## GraphState Contract

Defined in `app/graph/state.py`. This is the **single source of truth** for all inter-node data passing.

```python
# Terminal outcome of a graph run.  DB_UNAVAILABLE is set by
# connectivity_guard_node when the primary is unreachable; the graph ends right
# there, so no DDL/INSERT/DLQ/memory write has happened in that case.
TerminalStatus = Literal["SUCCESS", "DLQ", "PENDING_REVIEW", "DB_UNAVAILABLE"]


class GraphState(TypedDict):
    # ── Input ──────────────────────────────────────────────────────────────────
    payload: dict
    target_table: str
    source_id: str          # ingestion source (X-Source-ID header; "default" if none)
    job_id: str             # UUID assigned at enqueue time; flows through the graph for tracing

    # ── Connectivity guard output ──────────────────────────────────────────────
    db_reachable: bool      # False at init; set by connectivity_guard_node (graph entry)

    # ── InspectorAgent output ──────────────────────────────────────────────────
    drift_report: DriftReport | None

    # ── SemanticAnalysisAgent output ───────────────────────────────────────────
    semantic_context: SemanticContext | None

    # ── DDLAgent output ────────────────────────────────────────────────────────
    ddl_proposal: list[DDLProposal] | None

    # ── ValidationAgent output ─────────────────────────────────────────────────
    validation_result: ValidationResult | None

    # ── ExecutionAgent output ──────────────────────────────────────────────────
    insert_statement: InsertStatement | None
    execution_error: InsertExecutionError | None

    # ── HealingAgent state ─────────────────────────────────────────────────────
    heal_attempts: int
    last_heal_sql: str | None

    # ── MemoryAgent ────────────────────────────────────────────────────────────
    memory_written: bool

    # ── Terminal ───────────────────────────────────────────────────────────────
    terminal_status: TerminalStatus | None
    terminal_reason: str | None
```

**Rules:**
- Every node has the signature `async def node_name(state: GraphState) -> GraphState`
- Each node reads only the fields it needs and writes only its own output fields
- No node writes to another node's output fields
- Every field is initialised by `graph_worker.initial_state()`: `heal_attempts` to `0`, `memory_written` and `db_reachable` to `False`, `source_id` to `"default"` if none was sent, `job_id` to a fresh UUID
- Every node and router that branches on `terminal_status` handles all four values: an unhandled value silently skips writes

---

## Agent Node Contracts

Each node lives in `app/graph/nodes/{name}_node.py`. The node file contains one public function matching the LangGraph node signature. Business logic lives in the underlying module files — the node is a thin wrapper that reads GraphState, calls the module, and writes back.

---

### ConnectivityGuard Node

**File:** `app/graph/nodes/connectivity_guard_node.py` — the graph's **entry node** (plan.md Amendment A6)

**Reads from state:** `target_table`, `job_id` (logging only)

**Writes to state:** `db_reachable`; on failure also `terminal_status` and `terminal_reason`

**Calls:** `app/resilience/connectivity_guard.py` → `check_primary(settings.guard_timeout_s)`

| Primary answers `SELECT 1` within `GUARD_TIMEOUT_S` (2 s) | State written | Next |
|---|---|---|
| Yes | `db_reachable=True` | `inspector` |
| No | `db_reachable=False`, `terminal_status="DB_UNAVAILABLE"`, `terminal_reason="DB_UNAVAILABLE: …"` | END directly — `memory` and every other node skipped |

**Constraints:**
- **Never raises.** Any guard error is treated as "unreachable".
- One probe, **no retry**, on a **dedicated short-lived connection** to the primary: the primary pool's conninfo, or `POSTGRES_DSN` before the pool exists. It never borrows from the pool, so a saturated pool or a stale pooled connection can't cause a false `DB_UNAVAILABLE`. The time limit (libpq `connect_timeout` plus an outer `wait_for`) covers connect, query and close.
- Logs a partition event (WARNING, UTC timestamp) on failure.
- It is a liveness probe, not a consistency guarantee. DDL races between workers are prevented by consistent hashing (plan.md § Distributed DDL Serialization).
- No DDL, INSERT, DLQ, `column_presence_log` or memory write may happen on a `DB_UNAVAILABLE` run. `memory_node` keeps a defensive no-op branch for `DB_UNAVAILABLE`.
- The worker re-queues a `DB_UNAVAILABLE` job after 30 s and marks it `CRASHED` after 3 attempts. `/ingest/sync` returns 200 with `terminal_status: "DB_UNAVAILABLE"` only then.
- Only `app/workers/graph_worker.py` runs the graph. The API process must not import `app.graph.supervisor`.

---

### InspectorAgent Node

**File:** `app/graph/nodes/inspector_node.py`

**Reads from state:** `payload`, `target_table`

**Writes to state:** `drift_report`

**Calls:** `app/inspector/catalog.py`, `app/inspector/drift.py` (which uses `app/inspector/column_fit.py`), `app/inspector/presence.py`, `app/cache/schema_cache.py` (write and invalidate only)

**Schema cache (plan.md § Layer 6):** after its transaction has committed, the node writes `schema_cache:{target_table}` (`{column_name: data_type}`, TTL `SCHEMA_CACHE_TTL_S`), invalidating first if it created the table. A rollback leaves no entry. The node never reads the cache; its drift report always comes from live `information_schema`.

**Type inference rules (bool before int: `bool` is a subclass of `int`):**

| Python type | PostgreSQL inference |
|---|---|
| `bool` | `BOOLEAN` |
| `int` | `BIGINT`, or `NUMERIC` if it needs more than 64 bits |
| `float` | `DOUBLE PRECISION` |
| `str` | `TIMESTAMPTZ` if the whole string is a valid ISO 8601 timestamp with a zone, no finer than a microsecond, else `TEXT` |
| `dict` | `JSONB` |
| `list` | `JSONB` |
| `None` | Skip — produce no DriftItem |

**Classification of a value for an existing column (in this order):**

1. `NO_DRIFT` if `column_holds(column, value)` (`app/inspector/column_fit.py`): the column stores the value exactly, whatever its JSON type. `50` and `"19.99"` fit `NUMERIC`, `"42"` fits `BIGINT`, `"2026-01-02"` fits `DATE`, a number fits `TEXT`. The README has the full table.
2. `TYPE_WIDENING` if the matrix below has the pair **and** the wider type holds the value.
3. `TYPE_CONFLICT` otherwise.

`column_holds` must never say yes to a value PostgreSQL would reject or change. When unsure it says no, which gives a conflict. The INSERT read-back (`verified_insert.py`) is the safety net, not the classifier. When you add a type, add its values to `tests/test_column_fit.py`, which inserts every accepted value into a real column.

**Safe widening matrix:**

| Existing PG type | Incoming inferred | Widened to |
|---|---|---|
| `integer`, `smallint` | `BIGINT` | `BIGINT` |
| `character varying` | `TEXT` | `TEXT` |
| `real` | `DOUBLE PRECISION` or `BIGINT` | `DOUBLE PRECISION` |
| `numeric(p,s)` | `DOUBLE PRECISION`, `BIGINT` or `NUMERIC` | `NUMERIC` |

Every other pair is a `TYPE_CONFLICT`. A string is inferred as `TEXT` even if it holds a number, so it never widens a numeric column.

**Constraints:**
- Query only `information_schema.columns` and `information_schema.tables` — never `pg_catalog`
- Table bootstrap uses only `CREATE TABLE IF NOT EXISTS` — not routed through ValidationAgent
- Side effects: updates `column_presence_log` only — no writes to `schema_migration_log` or user tables

---

### SemanticAnalysisAgent Node

**File:** `app/graph/nodes/semantic_node.py`

**Reads from state:** `drift_report`, `target_table`, `payload`

**Writes to state:** `semantic_context`

**Calls:** `app/semantic/naming_conventions.py`, `app/semantic/rag_retriever.py`, `app/semantic/semantic_graph.py`, `app/cache/schema_cache.py`

**Schema cache:** the semantic layer is the **only reader**. The FK-candidate lookup in `semantic_graph.py` reads `schema_cache:{table}`; on a miss it queries `information_schema` and stores the result. A table that does not exist is not cached. Redis unreachable or an unreadable value → the database is read (fail-open). There is no in-process cache.

**Output type — `SemanticContext`:**
```python
@dataclass
class RAGExample:
    content: str
    record_type: str
    metadata: dict
    similarity_score: float

@dataclass
class GraphHint:
    source_table: str
    source_column: str
    related_table: str
    related_column: str
    relationship_type: str    # INFERRED_FK | NAMING_PATTERN | SHARED_PREFIX
    confidence: float

@dataclass
class SemanticContext:
    layer1_overrides: dict[str, str]     # column_name → overridden PG type
    rag_examples: list[RAGExample]       # top-5 from pgvector
    semantic_graph_hints: list[GraphHint]
    embedding_model_used: str            # "gemini" | "unavailable" | "circuit_open"
```

**Layer 1 — naming convention rules (`naming_conventions.py`, first match wins):**

| Pattern | Override type |
|---|---|
| ends with `_at`, `_time`, `_timestamp`, `_date` | `TIMESTAMPTZ` |
| ends with `_id` or starts with `id_` | `BIGINT` |
| starts with `is_`, `has_`, `can_`, `was_` | `BOOLEAN` |
| ends with `_count`, `_total`, `_qty`, `_quantity` | `BIGINT` |
| ends with `_amount`, `_price`, `_cost`, `_fee` | `NUMERIC(18,4)` |
| ends with `_url`, `_uri`, `_link`, `_href` | `TEXT` |
| ends with `_json`, `_data`, `_payload`, `_meta` | `JSONB` |
| ends with `_code`, `_key`, `_token`, `_hash` | `TEXT` |
| ends with `_log`, `_events`, `_history`, `_updates` | `JSONB` |
| ends with `_email`, `_phone`, `_address` | `TEXT` |

Layer 1 is pure functions — no I/O, no imports from DB modules. Apply only to `NEW_SCALAR` and `NEW_NESTED` drift items.

**The value decides.** A rule's type is used only if a column of that type keeps the actual value exactly; otherwise the override is dropped and the inferred type is used (a string `_id` is `TEXT`). Every caller that creates a column passes the values.

**Layer 2 — RAG retrieval (`rag_retriever.py`):**
- Embed the current drift context string: `"{table}.{col}: {drift_type} value_sample: {sample}"`
- Query `vector_drift_memory` with cosine similarity (`<=>` operator)
- Filter by relevant `record_type` values
- Return top-5 as `list[RAGExample]`
- If the Gemini embedding API is unavailable → return an empty list and set `embedding_model_used: "unavailable"` (`"circuit_open"` if its breaker is open). There is no local fallback: see [dependency reduction](../operations/dependency-reduction.md)

**Layer 3 — semantic graph (`semantic_graph.py`):**
- Query `vector_semantic_graph` for `source_table = target_table` OR `related_table = target_table`
- Also check for FK candidates: if any drift column ends with `_id`, query for tables where a column named `id` exists
- Return `list[GraphHint]` — empty list if none found. Only `INFERRED_FK` hints are produced today: `infer_shared_prefix_hints` is not called, and nothing creates `NAMING_PATTERN`
- Do not write to `vector_semantic_graph` here — writing is MemoryAgent's job
- **Self-referential FK guard (mandatory):** Before returning any `GraphHint`, filter out entries where `source_table == related_table`. Every bootstrapped table has an `id` PK column — without this guard, `orders.order_id` produces a false-positive `INFERRED_FK` hint back to `orders.id`. This guard must be in place at all times:
```python
hints = [h for h in raw_hints if h.source_table != h.related_table]
```

**Invocation condition:** SemanticAnalysisAgent runs only when the drift contains a `NEW_NESTED` or `TYPE_CONFLICT` item. For pure `NEW_SCALAR` / `TYPE_WIDENING` drift it is skipped and `semantic_context` remains `None`; the DDL node applies the Layer 1 name rules itself.

---

### DDLAgent Node

**File:** `app/graph/nodes/ddl_node.py`

**Reads from state:** `drift_report`, `semantic_context`, `target_table`, `source_id`

**Writes to state:** `ddl_proposal`

**Calls:** `app/agent/rule_engine.py`, `app/agent/llm_agent.py`, `app/agent/prompts.py`, `app/gateway/idempotency.py` (`ddl_dedup`)

**DDL dedup (plan.md § Layer 2 Part A):** before generating anything, the node looks up `idempotency:ddl:{sha256(source_id, target_table, drift_fingerprint)}` in Redis. A hit returns the cached `DDLProposal` list and **skips generation only** — validation and execution still run on it. The cache is never consulted for drift that contains a `TYPE_CONFLICT`, and proposals with `requires_human_review` are never cached. The key is written by `execution_node` after the DDL commits. Redis unreachable → no cache (fail-open).

**Output type — `DDLProposal`:**
```python
@dataclass
class DDLProposal:
    ddl_statement: str
    drift_type_label: str        # For schema_migration_log.drift_type
    llm_generated: bool
    requires_human_review: bool
    rag_context_used: list[dict] # Subset of SemanticContext.rag_examples used
    column_name: str             # The DriftItem this proposal addresses
    target_table: str
```

**Rule-based path — no LLM (`rule_engine.py`):**

| Condition | DDL output |
|---|---|
| `NEW_SCALAR`, `TEXT` (or Layer 1 override to `TEXT`, `_code`, `_key`, etc.) | `ALTER TABLE {t} ADD COLUMN {col} TEXT` |
| `NEW_SCALAR`, `BIGINT` (or Layer 1 override `_id`, `_count`) | `ALTER TABLE {t} ADD COLUMN {col} BIGINT` |
| `NEW_SCALAR`, `DOUBLE PRECISION` | `ALTER TABLE {t} ADD COLUMN {col} DOUBLE PRECISION` |
| `NEW_SCALAR`, `BOOLEAN` (or Layer 1 override `is_`, `has_`) | `ALTER TABLE {t} ADD COLUMN {col} BOOLEAN` |
| `NEW_SCALAR`, Layer 1 override `TIMESTAMPTZ` | `ALTER TABLE {t} ADD COLUMN {col} TIMESTAMPTZ` |
| `NEW_SCALAR`, Layer 1 override `NUMERIC(18,4)` | `ALTER TABLE {t} ADD COLUMN {col} NUMERIC(18,4)` |
| `NEW_SCALAR`, Layer 1 override `JSONB` | `ALTER TABLE {t} ADD COLUMN {col} JSONB` |
| `TYPE_WIDENING` | `ALTER TABLE {t} ALTER COLUMN {col} TYPE {new_type}` |

**LLM path — with RAG context:**
- Invoked for `NEW_NESTED` and `TYPE_CONFLICT` only
- Injects `semantic_context.rag_examples` as few-shot examples in the prompt
- Strips markdown fences from LLM output before returning
- Sets `llm_generated: True`
- Sets `requires_human_review: True` for `TYPE_CONFLICT`: the proposal is validated and recorded; it runs only when a person approves it
- `rag_context_used` populated from the examples actually injected

**Drift that contains a `TYPE_CONFLICT`:**
- The payload is always dead-lettered and nothing is executed for it, so only its `TYPE_CONFLICT` items get a proposal. New keys and widenings in the same payload get none.
- A column that already has a `PENDING_REVIEW` row in `schema_migration_log` (matched on `table_name` and `column_name`) is not proposed again.
- Neither is a column whose unexecuted proposal was rejected (`ROLLED_BACK`, `drift_type` `LLM_GENERATED`, `column_name` set). The node lists such columns in `drift_report.rejected`, and `terminal_reason` says that the change was rejected. A rejection outranks a newer pending row.
- If no column is left, the node dead-letters the payload as `TYPE_CONFLICT` without an LLM call. If the log cannot be read, the node asks the LLM.

**Constraints:**
- `rule_engine.py` must not import `llm_agent.py`
- `llm_agent.py` must not import `rule_engine.py`
- One `DDLProposal` per `DriftItem` — do not batch multiple columns into one DDL string
- The DDL node calls the rule engine or the LLM per drift item and stores a `list[DDLProposal]` on the state

**Known gap — `semantic_note` is not set on the scalar-only path:** when `semantic_context` is `None`, the Layer 1 overrides are applied to the DDL but not written to `schema_migration_log.semantic_note`, which is filled from `semantic_context.semantic_graph_hints`. It is a logging gap only.

---

### ValidationAgent Node

**File:** `app/graph/nodes/validation_node.py`

**Reads from state:** `ddl_proposal`, `target_table`, `drift_report`

**Writes to state:** `validation_result`; on a failure also `terminal_status` and `terminal_reason`

**Calls:** `app/validation/syntax.py`, `app/validation/allowlist.py`, `app/validation/schema_diff.py`

**Output type — `ValidationResult`:**
```python
@dataclass
class ValidationResult:
    passed: bool
    failure_reason: str | None
    failure_stage: str | None    # "SYNTAX" | "ALLOWLIST" | "SCHEMA_DIFF" | None
```

**Three checks — run in order, short-circuit on first failure:**

**1. Syntax (`syntax.py`):**
- Parse using `pglast`
- Reject if parse fails, empty, whitespace-only, or more than one statement
- `failure_stage: "SYNTAX"`

**2. Allowlist (`allowlist.py`):**
- Extract statement type from AST — not string matching
- Permit only: `ALTER TABLE ADD COLUMN`, `ALTER TABLE ALTER COLUMN TYPE`, `INSERT INTO`
- Reject `DROP`, `TRUNCATE`, `DELETE`, `UPDATE`, `CREATE`, `GRANT`, `REVOKE`, `COPY`, `SET`, `DO`
- Exactly one statement; for `ALTER TABLE`, exactly one subcommand, for the proposal's table and column. A `TYPE_CONFLICT` proposal must be `ALTER COLUMN ... TYPE`: `ADD COLUMN` is refused, so there are no shadow columns. A flattened or batched proposal is rejected
- Column constraints: only `DEFAULT`, `NULL`, `NOT NULL`. `USING` may only cast the column itself
- `INSERT`: one row of `VALUES` with named columns into the target table; no `WITH`, no `ON CONFLICT`
- Expressions: constants, parameters, columns, casts, operators and the pure functions in `_PURE_FUNCTIONS`; no subqueries
- System tables and `pg_*` names are never a valid target
- `failure_stage: "ALLOWLIST"`

**3. Schema diff (`schema_diff.py`):**
- Re-query `information_schema.columns` — never use cached snapshot
- For `ADD COLUMN`: confirm column does NOT yet exist
- For `ALTER COLUMN TYPE`: confirm column exists and current type matches `DriftItem.existing_pg_type`
- For `ALTER COLUMN TYPE`: the change must keep every value the current type can hold (`type_change.py`), and `USING` may only cast the column straight to the new type. `ddl_runner` checks this again before it executes
- `failure_stage: "SCHEMA_DIFF"`

**Constraints:**
- ValidationAgent has no knowledge of LLM or `schema_migration_log`. It reaches the DLQ only through `app.healing.loop.dead_letter`
- Returns `ValidationResult`. The only exception out of this node is `JobAlreadyWrittenError`, when an earlier run of the job has already stored the payload
- All three checks independently unit-testable
- Schema diff check is skipped for INSERT rewrites from HealingAgent (syntax + allowlist only)
- `run_ddl` and `execute_insert` repeat the allowlist check, and every statement that is not a literal in our code goes through `app.db.connection.execute_single`, which PostgreSQL rejects if it holds more than one statement

**On failure** (any stage) the proposal is neither run nor recorded, nothing else in the payload runs, and the supervisor routes to memory:
- A `TYPE_CONFLICT` proposal (`requires_human_review`): one dead-letter row with `failure_reason: TYPE_CONFLICT`, `terminal_status: "DLQ"`, and a `terminal_reason` that ends `Validation failed (STAGE) for column: reason`. The refused SQL is not stored. In a payload with several conflicts, one refusal means none is recorded.
- Any other proposal: the same with `failure_reason: VALIDATION_REJECTED` and `terminal_reason` `Validation failed (STAGE): reason`.

No node sets `terminal_status: "PENDING_REVIEW"` any more. The value is still accepted by the types and routers; `PENDING_REVIEW` is the status of a proposal in `schema_migration_log`.

---

### ExecutionAgent Node

**File:** `app/graph/nodes/execution_node.py`

**Reads from state:** `ddl_proposal`, `validation_result`, `payload`, `target_table`, `semantic_context`, `drift_report`, `source_id`

**Writes to state:** `insert_statement`, `execution_error`

**Calls:** `app/execution/ddl_runner.py`, `app/execution/insert_builder.py`, `app/execution/query_runner.py`, `app/gateway/idempotency.py` (`ddl_dedup_store`), `app/cache/schema_cache.py` (`invalidate_schema`)

**Schema cache invalidation:** each DDL statement commits on its own, so the node invalidates `schema_cache:{table}` after `run_all_ddl` whether it succeeded or a later statement failed. It never reads the cache.

**DDL dedup write:** once `run_all_ddl` has committed, the node stores the executed proposals under the DDL-dedup key (`ddl_dedup_store`; TTL `IDEMPOTENCY_DDL_TTL_S`). It is best effort and never raises; a failed DDL writes nothing.

**Proposals that need a review (`TYPE_CONFLICT`):** if any proposal has `requires_human_review`, the node executes nothing, neither DDL nor INSERT. It writes one `PENDING_REVIEW` row per proposal (`ddl_runner.record_for_review`, all or none), dead-letters the payload with `failure_reason: TYPE_CONFLICT` and sets `terminal_status: "DLQ"`. If the proposals cannot be recorded, the payload is still dead-lettered. `run_ddl` refuses such a proposal.

**Review (`PATCH /dashboard/migration/{id}/review`, `app/routers/dashboard.py`):** `ddl_runner.review_proposal` handles a `PENDING_REVIEW` row (otherwise 409). `column_name` set on a pending row means it was never executed: approving it runs its DDL in one transaction with the log row, after checking against the live schema that the table and column exist, that no stored value can be lost, and that the new type holds the value that caused the proposal. A failed check is a 409 and the row stays pending; a lock or statement timeout (20 s in all) is a 503. Rows from older versions have no `column_name`; their DDL had run, so approving only updates the log. Rejecting runs nothing. Dead-lettered payloads are never replayed. `GET /dashboard/review/pending` returns `approvable` for each pending migration.

**DDL execution (`ddl_runner.py`):**
- Wrap in `BEGIN; {ddl}; COMMIT;` — explicit transaction, not autocommit
- On success: write to `schema_migration_log` including `semantic_note` from `semantic_context.semantic_graph_hints` and `rag_context_used` from `ddl_proposal`
- On exception: `ROLLBACK`, raise `DDLExecutionError` — ExecutionAgent catches, sets `execution_error`, routes to healing

**INSERT construction (`insert_builder.py`):**
- Re-query `information_schema.columns` after DDL commits — always fresh, never cached
- Order columns by `ordinal_position`
- Exclude `id`, `ingested_at`
- Bind `None` for schema columns absent from payload
- Return `InsertStatement(sql: str, bound_values: list)` as matched pair

**INSERT execution (`query_runner.py`):**
- Execute with parameterized `bound_values` — never string-interpolated values
- Never server-prepared; floats are bound as `numeric` so they are not cut to 15 digits
- The row is then read back (`verified_insert.py`) and kept only if it holds every payload value
- On success: return inserted row `id`. `job_writes.record` commits a marker for the job in the same transaction; a second write for the same job raises `JobAlreadyWrittenError`, which rolls the row back
- On exception: raise `InsertExecutionError` with `pg_error_message` and `pg_traceback` attached

---

### HealingAgent Node

**File:** `app/graph/nodes/healing_node.py`

**Reads from state:** `execution_error`, `insert_statement`, `payload`, `target_table`, `heal_attempts`

**Writes to state:** `heal_attempts`, `last_heal_sql`, `terminal_status`, `terminal_reason`

**Calls:** `app/healing/loop.py`, `app/semantic/rag_retriever.py`, `app/agent/llm_agent.py`, ValidationAgent logic

**Loop (`loop.py`):**
```
1. Embed execution_error.pg_error_message
2. Query vector_drift_memory for similar DLQ_RECORD entries (top-3)
3. Inject RAG examples into PROMPT_SELF_HEAL
4. LLM returns rewritten INSERT sql
5. Strip markdown fences
6. Run syntax + allowlist validation only (no schema_diff for INSERT rewrites); the rewrite must be one INSERT into the target table
7. If validation fails → increment heal_attempts, set last_heal_sql, return state (supervisor retries)
8. If validation passes (and the statement ends with RETURNING id) → execute via query_runner.py,
   then read the row back inside the same savepoint. Unless every non-null payload value is in
   the column of its own key, roll it back and treat it as a failed execution
9. If execution succeeds → set terminal_status "SUCCESS", return state
10. If execution fails → increment heal_attempts, set last_heal_sql, return state (supervisor retries)
11. If heal_attempts == max_retries → write to dlq_ingestion_failures, set terminal_status "DLQ"
```

**DLQ bypass — skip loop, write directly to DLQ and set terminal:**
- `ValidationResult.failure_stage == "ALLOWLIST"` on the original execution failure
- PostgreSQL error code `23505` (unique violation)
- PostgreSQL error code `23503` (foreign key violation)
- The first INSERT did not keep a value exactly (`VALUE_NOT_KEPT`, from `app/execution/verified_insert.py`, which reads every inserted row back and rolls it back on a mismatch)

**Constraints:**
- Never modify `state["payload"]`
- `retry_count` in DLQ record = actual `heal_attempts`, not `max_retries`
- `rag_context_used` in DLQ record = the RAG examples retrieved during healing

**DLQ write contract — a DLQ row is never silently lost:**
- **Savepoint per attempt.** `execute_insert` (`app/execution/query_runner.py`) runs every INSERT attempt, the original and each heal, inside `async with conn.transaction():`. Inside the connection's open transaction that is a savepoint, so a failed attempt rolls back only itself. The transaction is not left aborted, so the next attempt and `write_dlq` still work on the same connection. Work done earlier in the transaction is untouched, and DDL that already committed is never rolled back.
- `write_dlq` itself writes inside a savepoint, so a failed DLQ write cannot poison the caller's transaction. If the connection it is given is already in a failed transaction (`conn.info.transaction_status == INERROR`, from a caller that ran a failing statement without a savepoint), it writes the row on a **fresh pool connection in its own transaction**.
- `write_dlq` returns `True` when the row was written and `False` otherwise. It **never raises** into the graph and is **never retried** (it is a write).
- If the write fails, `write_dlq` logs at **CRITICAL** with the table, the failure reason and a SHA-256 of the payload (never the payload values, and not the driver message, which can echo them). The caller then sets `terminal_reason` to `DLQ_WRITE_FAILED: <original reason>`. `terminal_status` stays `"DLQ"`, so every router still handles the run. The same applies to the DDL-level dead letter in `ddl_node`.
- The dead-letter row and the job's marker in `ingestion_job_writes` are committed together, so a job that is run again after a crash cannot be dead-lettered twice, nor stored and dead-lettered.
- A failed write counts in `dlq_write_failures_total`, which the `DeadLetterWriteFailed` alert watches.
- Every DLQ path writes exactly one `dlq_ingestion_failures` row and no user-table row: healing exhaustion, LLM unavailable in healing, DLQ bypass, a rewritten INSERT failing syntax or allowlist (`_pending_dlq`, written by `healing_node`), a `TYPE_CONFLICT` recorded for review (`execution_node`), a `TYPE_CONFLICT` proposal that failed validation (`validation_node`), and the three DDL-level reasons.

---

### MemoryAgent Node

**File:** `app/graph/nodes/memory_node.py`

**Reads from state:** entire `GraphState`

**Writes to state:** `memory_written: True`

**Calls:** `app/semantic/vector_store.py`, `app/semantic/semantic_graph.py`

**Always the final node before END. Runs regardless of terminal_status.**

**Writes on `terminal_status == "SUCCESS"`:**
- `DRIFT_EVENT` record per resolved drift item: `"{table}.{col}: {inferred_type} → {ddl}"`, outcome `SUCCESS`
- `SCHEMA_SNAPSHOT` record: concatenated current schema of target table
- `VALIDATED_DDL` record: the DDL that passed validation

**Writes on `terminal_status == "DLQ"`:**
- `DLQ_RECORD` record: `"{table}.{col}: error: {pg_error_message}"`
- `DRIFT_EVENT` record with outcome `DLQ`

**Always writes cross-table graph hints** when `semantic_context.semantic_graph_hints` is non-empty AND `confidence > 0.7`:
- Write to `vector_semantic_graph`

**Constraints:**
- MemoryAgent is the only node that writes to `vector_drift_memory` and `vector_semantic_graph`
- No other node writes to pgvector directly
- If a write to pgvector fails, log the error but do not raise — memory writes are best-effort and must never block the HTTP response

---

## Concurrency

- **Across workers:** every table is assigned to one worker stream by a hash of its name (`app/queue/streams.py`), and one process at a time consumes a stream (a lease in Redis). Two workers never migrate the same table.
- **Within a process:** `app/queue/fcfs.py` holds one `asyncio.Lock` per table name. The worker holds it for the whole graph run of a job, so the next job for that table inspects the schema after the previous migration.
- Do not remove or narrow the lock scope without replacing what it guarantees: no concurrent DDL on one table.

---

## Semantic Layer Contracts

### `app/semantic/embeddings.py`

**Public interface:**
```python
async def embed(text: str) -> tuple[list[float], str]:
    # Returns (embedding_vector, model_used)
    # model_used: "gemini" | "unavailable"
    # Vector is always length 768
```

**Provider:** Gemini `gemini-embedding-001` with `output_dimensionality=768`, the only provider.

**On API failure:** Raise `EmbeddingUnavailableError`. Callers handle graceful degradation (empty RAG context). MemoryAgent catches write failures and logs without raising.

**Resilience:** every call runs inside the `gemini_embedding` circuit breaker. Inside it, the API call is retried on transient errors (connection, timeout, 5xx), so one `embed()` counts as at most one breaker failure. When the circuit is OPEN, `embed()` raises `EmbeddingCircuitOpenError` without calling the API, and SemanticAgent reports `embedding_model_used: "circuit_open"`.

**Gemini model note:** Confirm `gemini-embedding-001` is available on the active API key before deploying. Model availability varies by account tier. Check current available models at `https://ai.google.dev/gemini-api/docs/models` if a 404 is returned.

**Constraints:**
- Never mix embedding dimensions in the same pgvector index query
- No local fallback: Gemini is the only embedding provider, by decision

### `app/semantic/vector_store.py`

**Public interface:**
```python
async def write_embedding(
    embedding: list[float],
    content: str,
    record_type: str,
    metadata: dict,
    db_conn: AsyncConnection
) -> None: ...

async def search_similar(
    embedding: list[float],
    record_type_filter: str | None,
    top_k: int,
    db_conn: AsyncConnection
) -> list[dict]: ...
```

**SQL for similarity search:**
```sql
SELECT content, record_type, metadata,
       1 - (embedding <=> $1::vector) AS similarity_score
FROM vector_drift_memory
WHERE ($2::text IS NULL OR record_type = $2)
ORDER BY embedding <=> $1::vector
LIMIT $3;
```

**Constraints:**
- Embedding rows are written and searched through this module (`memory_node.py` also updates the confidence of an existing graph row itself)
- `record_type` values: `DRIFT_EVENT`, `SCHEMA_SNAPSHOT`, `DLQ_RECORD`, `VALIDATED_DDL`
- Write failures are caught and logged — never raised out of MemoryAgent

### `app/semantic/naming_conventions.py`

**Public interface:**
```python
def apply_layer1(column_name: str, drift_type: DriftType) -> str | None:
    # Returns overridden PG type string, or None if no pattern matches
    # Only applies to NEW_SCALAR and NEW_NESTED drift types
```

Pure functions only — no async, no I/O, no DB imports.

---

## pgvector Interaction Rules

- pgvector extension is enabled via `CREATE EXTENSION IF NOT EXISTS vector;` in `metadata_tables.py`
- All vector columns are `vector(768)` — fixed dimension, always
- IVFFlat index on `vector_drift_memory`: `CREATE INDEX IF NOT EXISTS ON vector_drift_memory USING ivfflat (embedding vector_cosine_ops) WITH (lists = 100);`
- Index on `vector_semantic_graph` similarly
- Embedding writes and similarity searches go through `app/semantic/vector_store.py`
- Cosine similarity operator: `<=>` (pgvector cosine distance — lower is more similar; use `1 - (embedding <=> query)` for score)
- Never use `<->` (L2) or `<#>` (inner product) — cosine only

---

## LLM Integration Rules

All LLM calls of the ingestion pipeline are in `app/agent/llm_agent.py`. The one other caller is the dashboard's Analysis endpoint (`app/routers/dashboard.py`), which calls Gemini (`gemini-3.5-flash`) itself.

**Call types:**

| Call type | Template | Trigger | RAG injected? |
|---|---|---|---|
| Nested DDL | `PROMPT_NESTED_DDL` | `NEW_NESTED` drift | Yes — `rag_examples` as few-shots |
| Conflict resolution | `PROMPT_TYPE_CONFLICT` | `TYPE_CONFLICT` drift | Yes — past conflict resolutions |
| Self-healing | `PROMPT_SELF_HEAL` | `InsertExecutionError` in HealingAgent | Yes — similar DLQ records |

**Provider failover:**
1. Groq, model `qwen/qwen3.8-27b`. Before changing it, check availability at `https://console.groq.com/docs/models`: Groq decommissions models.
2. On failure (`429`, timeout or any other error) → wait 2s → retry once on Groq
3. On second Groq failure → Gemini fallback, model `gemini-3.5-flash`. Before changing it, check availability at `https://ai.google.dev/gemini-api/docs/models`.
4. On Gemini failure → raise `LLMUnavailableError`

**Time limits:** each provider gets `LLM_TIMEOUT_S` (45 s) in total, enforced by `_within_limit` inside its breaker; Groq and then Gemini fit into `INGEST_SYNC_TIMEOUT_S`. Never call an SDK without passing it the limit: the Gemini SDK retries for 10 minutes by default. An embedding attempt gets `EMBEDDING_TIMEOUT_S` (10 s).

**Empty API keys:** if `GROQ_API_KEY` or `GEMINI_API_KEY` is empty or whitespace, the matching provider call (Groq LLM, Gemini LLM, Gemini embedding) raises its unavailable error immediately (`LLMMissingKeyError` / `EmbeddingMissingKeyError`). No SDK client is built and no network call is made. It counts as a breaker failure. A WARNING naming the variable, never the value, is logged once per provider per process.

**Circuit breakers (plan.md § Layer 7):** Groq calls run inside the `groq` breaker and Gemini calls inside `gemini_llm`. All three call types are covered, self-heal included. If `groq` is OPEN, the call goes straight to Gemini. If no provider produced output and at least one was skipped because its circuit was OPEN, the agent raises `LLMCircuitOpenError`, a subclass of `LLMUnavailableError`. DDLAgent then DLQs with `terminal_reason` starting `LLM_CIRCUIT_OPEN`. LLM generation gets no retry decorator: the breaker covers it.

**httpx version pin (mandatory):** The Groq SDK uses a `proxies` kwarg that was removed in `httpx>=0.28`. Pin `httpx<0.28` in `requirements.txt`. If this pin is ever removed and a `TypeError: Client.__init__() got an unexpected keyword argument 'proxies'` appears — restore the pin immediately, do not attempt to patch the Groq SDK.

**Output rules:**
- Strip ` ```sql ` and ` ``` ` fences before returning
- Empty output after stripping → raise `LLMEmptyResponseError`
- Never return LLM output directly to a database operation — always through ValidationAgent

**Token limits:**
- Max input: 2048 tokens
- Max output: 512 tokens
- If schema + payload + RAG context exceeds input limit → truncate payload to keys only, truncate RAG to top-3

---

## Database Interaction Rules

- **Driver:** `psycopg3` (`psycopg[binary,pool]`) — async interface only
- No `psycopg2`, no `asyncpg`, no SQLAlchemy
- The graph takes its connections from the pools in `app/db/connection.py`. The exceptions open a connection of their own on purpose: the connectivity guard, the CLI (read-only) and the dashboard's queries against other databases
- Pool settings: `primary_pool` `min_size=2`, `max_size=10`; `replica_pool` `max_size=20`, read-only
- All user-data queries use `%s` parameterized placeholders — never f-strings or `.format()` with payload values
- All DDL inside explicit `BEGIN; ... COMMIT;` — never `autocommit=True` for DDL
- `information_schema` only for schema inspection — never `pg_catalog`
- Both pools run `AsyncConnectionPool.check_connection` on every checkout. A connection killed server-side is replaced transparently.
- Acquiring a connection in `get_connection()` / `get_replica_connection()` is retried (backoff + full jitter) on **connection errors only** (`psycopg.OperationalError`). It is never retried on `PoolTimeout`, `PoolClosed` or `TooManyRequests`, so the worst case is one pool timeout. Statements are never retried: no retry on DDL, INSERT, DLQ or memory writes.
- `metadata_tables.py` bootstraps all system tables on startup using `CREATE TABLE IF NOT EXISTS` and `CREATE EXTENSION IF NOT EXISTS vector` — this is the only place CREATE TABLE appears outside of user table bootstrapping

---

## INSERT Construction Contract

The most critical correctness requirement. Any deviation breaks the self-healing loop's failure attribution.

**Always:**
- Re-query `information_schema.columns` after any DDL commit — never use a snapshot
- Order columns by `ordinal_position`
- Use `%s` positional parameters
- Return `InsertStatement(sql, bound_values)` as a matched pair
- Bind `None` for schema columns absent from the payload

**Never:**
- String-interpolate payload values into SQL
- Use `SELECT *` in INSERT
- Use `json_populate_record`, `row_to_json`, or any JSON-to-row PostgreSQL function
- Assume column order from a previous query
- Split `sql` and `bound_values` — they are always passed and used together

**Correct example:**
```python
InsertStatement(
    sql="INSERT INTO orders (order_id, amount, shipped_at) VALUES (%s, %s, %s)",
    bound_values=[1002, 49.99, "2026-09-17T10:00:00Z"]
)
```

**Incorrect (never do this):**
```python
# Wrong — string interpolation
sql = f"INSERT INTO orders VALUES ({payload['order_id']})"

# Wrong — json_populate_record
sql = "INSERT INTO orders SELECT * FROM json_populate_record(null::orders, %s)"

# Wrong — SELECT *
sql = "INSERT INTO orders SELECT * FROM ..."
```

---

## Error Handling Contract

| Error class | Defined in | Raised by | Caught by |
|---|---|---|---|
| `DDLExecutionError` | `app/execution/ddl_runner.py` | `ddl_runner.py` | `execution_node.py` |
| `InsertExecutionError` | `app/execution/query_runner.py` | `query_runner.py` | `execution_node.py`, `healing/loop.py` |
| `LLMUnavailableError` | `app/agent/llm_agent.py` | `llm_agent.py` | node that called LLM → DLQ |
| `LLMEmptyResponseError` | `app/agent/llm_agent.py` | `llm_agent.py` | node that called LLM → DLQ |
| `EmbeddingUnavailableError` | `app/semantic/embeddings.py` | `embeddings.py` | `semantic_node.py` → empty RAG context |
| `EmbeddingCircuitOpenError` (subclass of `EmbeddingUnavailableError`) | `app/semantic/embeddings.py` | `embeddings.py` (`gemini_embedding` breaker OPEN) | `rag_retriever.py` / `semantic_node.py` → empty RAG, `embedding_model_used="circuit_open"`; MemoryAgent → zero vector |
| `LLMCircuitOpenError` (subclass of `LLMUnavailableError`) | `app/agent/llm_agent.py` | `llm_agent.py` (provider breaker(s) OPEN) | `ddl_node.py` → DLQ `LLM_CIRCUIT_OPEN: …`; `healing/loop.py` as `LLMUnavailableError` |
| `CircuitOpenError` | `app/resilience/errors.py` | `circuit_breaker.py` | `llm_agent.py`, `embeddings.py` (translated to the two errors above) |

**Rules:**
- The LLM, DDL and INSERT errors carry `message`, `pg_error_message` and `pg_traceback`
- Raise typed errors, not bare `Exception`
- Errors that decide the outcome of a job propagate to the node, which writes it to GraphState. Best-effort steps (memory, cache, metrics) log and carry on
- `EmbeddingUnavailableError` never dead-letters a payload: the semantic layer degrades, and the LLM is still called without retrieved examples

---

## Safety Invariants

The tests and the design depend on these. A change that breaks one needs a design discussion first.

- The engine never generates or runs `DROP`, `TRUNCATE` or `DELETE` against user tables, and the allowlist rejects them
- No LLM output is executed without passing validation
- A proposal with `requires_human_review` is never executed by the graph: it is recorded as `PENDING_REVIEW`, and only `ddl_runner.review_proposal` runs it, on approval
- A payload, or its dead-letter row, is written in the same transaction as its marker (`job_writes.record`)
- A change is never marked `APPLIED` unless it was executed
- Only `memory_node` writes to `vector_drift_memory` and `vector_semantic_graph`
- Only `app/execution/ddl_runner.py` writes to `schema_migration_log`
- Only `app/healing/loop.py` inserts into `dlq_ingestion_failures` (the dashboard router marks rows resolved)
- SQL is never built by interpolating payload values; only checked identifiers are placed in statement text
- INSERTs use explicit columns: no `json_populate_record`, no `SELECT *`
- DDL never runs with `autocommit=True`
- Vectors are always 768-dimensional
- Embedding calls go through `app/semantic/embeddings.py`
- A node never writes another node's GraphState fields

---

## Changing Shared Contracts

Open an issue or discuss these before writing the code:

- `GraphState` field names or types, or which fields a node reads and writes
- `DriftType` values
- Public function signatures
- The order of the LLM providers, or adding a provider (`llm_agent.py` and the README change with it)
- A new system table
- The scope of the table lock
- Caching for schema inspection or embedding queries

If you change the default of `SELF_HEAL_MAX_RETRIES`, update the verification scenarios in the README.

---

## Testing Expectations

**Framework:** `pytest` + `pytest-asyncio`

**Test database:** a database of its own, `etl_test` by default (`TEST_POSTGRES_DSN`). Never point the tests at data you care about. `conftest.py` bootstraps the tables and cleans up afterwards.

**LLM:** run the tests with blank keys; no test needs a real LLM call. Patch the function where it is used (`app.graph.nodes.ddl_node.generate_nested_ddl`), not where it is defined: `ddl_node` imports the names.

**Running:** `GROQ_API_KEY= GEMINI_API_KEY= .venv/bin/python -m pytest tests`, with `db` and `redis` up, uses `etl_test` and Redis DB 15.

**Mock embedding client:** `conftest.py` provides `mock_embed` fixture returning fixed-length `[0.1] * 768` vectors. No test needs Gemini.

**Coverage targets:**

| Test file | Required scenarios |
|---|---|
| `test_inspector.py` | All 5 DriftTypes; bool-before-int ordering; None skipping; table bootstrap |
| `test_semantic.py` | Layer 1 — each pattern; Layer 1 — no match returns None; Layer 2 — top-K returned; Layer 2 — empty on unavailable; Layer 3 — FK hint detected; Layer 3 — empty if no related tables |
| `test_rule_engine.py` | All 8 rule-based DDL mappings including Layer 1 overrides |
| `test_validation.py` | Each permitted statement passes all 3 checks; each blocked statement fails allowlist; malformed SQL fails syntax; stale schema fails schema_diff |
| `test_insert_builder.py` | All columns present; some columns absent (NULL binding); correct positional param order; fresh schema re-query after DDL |
| `test_healing_loop.py` | Success on retry 1; success on retry 2; exhaustion at retry 3; bypass for 23505; bypass for ALLOWLIST failure; RAG context populated in DLQ record |
| `test_memory_agent.py` | SUCCESS writes all 3 record types; DLQ writes DLQ_RECORD + DRIFT_EVENT; graph hints written when confidence > 0.7; graph hints not written when confidence ≤ 0.7; write failure does not raise |
| `test_queue.py` | Two concurrent coroutines on same table serialize; different tables don't block; second request re-runs inspector after lock release |
| `test_graph_integration.py` | All 7 verification scenarios from README end-to-end against test DB |

---

## Prompt Engineering Guidelines

All prompt templates in `app/agent/prompts.py`. Named constants, not inline strings.

The templates are `PROMPT_NESTED_DDL`, `PROMPT_TYPE_CONFLICT` and `PROMPT_SELF_HEAL`.

**Rules for all prompts:**
- Keep the "No explanation. No markdown." instruction
- Always include `{schema_snapshot}`: the LLM must know the current schema
- Always include `{rag_examples}` — pass empty string if no examples retrieved
- Truncate `{value_sample}` to 200 characters maximum
- Truncate `{rag_examples}` to top-3 if token budget is tight
- What a prompt asks for must pass the allowlist (see ValidationAgent)

---

## Dependency & Environment Notes

**Python:** 3.12

**Key packages:**
- `fastapi` + `uvicorn[standard]`
- `psycopg[binary,pool]` — psycopg3 async
- `langgraph` — agent graph orchestration
- `pglast` — PostgreSQL AST parser for validation layer
- `groq` — Groq SDK
- `google-generativeai` — Gemini SDK (LLM + embedding)
- `httpx<0.28` — pinned; Groq SDK incompatible with `httpx>=0.28` (`proxies` kwarg removed)
- `pgvector` — Python pgvector client for psycopg3
- `pydantic` v2 + `pydantic-settings`
- `pytest` + `pytest-asyncio`

**Not used:** `sentence-transformers`. The local embedding fallback was removed to keep the image small; see [dependency reduction](../operations/dependency-reduction.md).

**Environment variables:** every setting is declared in `app/config.py`, with its default and a description in `.env.example`. Do not read `os.environ` for settings or hard-code values.

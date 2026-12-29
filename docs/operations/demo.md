# DEMO.md — Live Demonstration Guide
## Autonomous Schema Drift & ETL Migration Engine

> A guide to trying the system by hand.
> All payloads target `etl_db`. Send each payload via the **Payload Tester** page
> at `http://localhost:9999/tester` or directly via curl as shown.
> The Execution Trace panel on the right side of the Payload Tester shows the
> full node-by-node breakdown after each send.

---

## System Overview

This system is a **self-healing, agentic ETL ingestion engine**. It accepts JSON
payloads over a REST webhook and autonomously:

1. Detects when incoming data no longer matches the live PostgreSQL schema
2. Decides what schema change is needed — without human intervention
3. Generates and validates the DDL (schema alteration SQL)
4. Executes the migration and inserts the data
5. Heals itself if the insert fails, using past failures as context
6. Writes every outcome to a vector memory store for future learning

### Key Technologies Used

| Component | Technology | Purpose |
|---|---|---|
| API layer | **FastAPI** (Python) | Webhook endpoint, dashboard REST API |
| Agent orchestration | **LangGraph** | Stateful multi-agent supervisor graph |
| Database | **PostgreSQL 16** | User data storage, audit logs |
| Vector memory | **pgvector** | Stores embeddings of past events for RAG retrieval |
| Embeddings | **Gemini gemini-embedding-001** | Converts drift context to 768-dim vectors |
| LLM reasoning | **Groq** (primary) → **Gemini** (fallback) | DDL generation for complex cases, self-healing |
| SQL validation | **pglast** | AST-based SQL parser — validates every DDL before execution |
| Dashboard frontend | **React 18 + Vite + TypeScript** | Live monitoring, review queue, payload testing |
| Styling | **Tailwind CSS** | Dashboard UI |
| Queue | **Redis Streams** | Jobs from the API to the worker process |
| Containerisation | **Docker Compose** | PostgreSQL and Redis; the API and the worker run on the host |

### The Agent Graph

Every payload passes through this pipeline, after a connectivity check on the database. Nodes
are skipped when not needed.

```
Connectivity guard → Inspector → Semantic → DDL → Validation → Execution → Healing → Memory
```

| Node | What it does |
|---|---|
| **Inspector** | Queries `information_schema`, compares payload keys/types against live schema, produces a Drift Report |
| **Semantic** | Three-layer analysis: naming conventions → pgvector RAG retrieval → cross-table relationship graph |
| **DDL** | Generates `ALTER TABLE` SQL — rule-based for simple cases, LLM-assisted for complex ones |
| **Validation** | Three-stage gate: syntax check (pglast) → allowlist check → live schema diff |
| **Execution** | Runs DDL in a transaction, builds and executes a parameterised INSERT |
| **Healing** | On INSERT failure: embeds the error, retrieves similar past failures, asks LLM to rewrite SQL, retries up to 3× |
| **Memory** | Writes all outcomes (embeddings of drift events, DDL, errors) to pgvector for future RAG |

---

## Demo Scenarios

---

## SECTION 1 — Drift Type Scenarios

### Scenario D1 — NO_DRIFT (Clean Insert, Known Table)

**What it demonstrates:** When all payload keys already exist in the schema with
compatible types, the system skips the DDL path entirely and goes straight to INSERT.
No LLM call, no schema change, fastest possible path.

**Why this matters:** Shows the system does not over-engineer simple cases.
The Inspector confirms no drift and routes directly to Execution.

**Payload — D1a (tenants table):**
```json
{
  "table": "tenants",
  "payload": {
    "company_name": "Bluewave Technologies",
    "domain": "bluewave.example",
    "billing_email": "billing@bluewave.example",
    "plan_tier": "growth",
    "account_status": "active",
    "employee_count": 120,
    "country_code": "US",
    "created_at": "2026-09-24T09:00:00Z",
    "updated_at": "2026-09-24T09:00:00Z"
  }
}
```

**Expected trace:**
- Inspector → NO_DRIFT on all columns
- Semantic → skipped
- DDL → skipped
- Validation → skipped
- Execution → INSERT succeeds (all columns already exist)
- Memory → SUCCESS written to pgvector
- **Terminal: SUCCESS**

---

**Payload — D1b (users table):**
```json
{
  "table": "users",
  "payload": {
    "tenant_id": 1,
    "full_name": "Priya Nair",
    "email": "priya.nair@bluewave.example",
    "role": "admin",
    "account_status": "active",
    "email_verified": true,
    "login_count": 0,
    "created_at": "2026-09-24T09:05:00Z",
    "updated_at": "2026-09-24T09:05:00Z"
  }
}
```

**Expected trace:**
- Inspector → NO_DRIFT on all columns
- Semantic → skipped
- DDL → skipped
- Execution → INSERT succeeds
- **Terminal: SUCCESS**

---

### Scenario D2 — NEW_SCALAR (New Simple Column)

**What it demonstrates:** A payload introduces a key that does not exist in the
schema yet. The value is a simple scalar (string, number, boolean). The Inspector
classifies this as `NEW_SCALAR`. The DDL node generates an `ADD COLUMN` statement
using rule-based logic — no LLM needed.

**Why this matters:** This is the most common real-world drift scenario. A developer
adds a new field to their application and the database catches up automatically.

**Payload — D2a (new text column on tenants):**
```json
{
  "table": "tenants",
  "payload": {
    "company_name": "Driftware Ltd",
    "domain": "driftware.example",
    "billing_email": "ops@driftware.example",
    "plan_tier": "enterprise",
    "account_status": "active",
    "created_at": "2026-09-24T10:00:00Z",
    "updated_at": "2026-09-24T10:00:00Z",
    "referral_source": "techcrunch-article"
  }
}
```

**Expected trace:**
- Inspector → `referral_source: NEW_SCALAR` (inferred TEXT)
- Semantic → skipped (pure scalar, no Layer 1 name match)
- DDL → `ALTER TABLE tenants ADD COLUMN referral_source TEXT` (rule-based, no LLM)
- Validation → passes all 3 checks
- Execution → DDL committed, INSERT succeeds
- Memory → DRIFT_EVENT + SCHEMA_SNAPSHOT + VALIDATED_DDL written
- **Terminal: SUCCESS**

---

**Payload — D2b (new boolean column on users):**
```json
{
  "table": "users",
  "payload": {
    "tenant_id": 1,
    "full_name": "Carlos Mendez",
    "email": "carlos@driftware.example",
    "role": "member",
    "account_status": "active",
    "email_verified": false,
    "login_count": 0,
    "created_at": "2026-09-24T10:10:00Z",
    "updated_at": "2026-09-24T10:10:00Z",
    "onboarding_complete": false
  }
}
```

**Expected trace:**
- Inspector → `onboarding_complete: NEW_SCALAR` (inferred BOOLEAN — bool checked before int)
- DDL → `ALTER TABLE users ADD COLUMN onboarding_complete BOOLEAN` (rule-based)
- Validation → passes
- Execution → INSERT succeeds
- **Terminal: SUCCESS**

---

### Scenario D3 — NEW_SCALAR with Layer 1 Semantic Override

**What it demonstrates:** The new column name matches a naming convention pattern
defined in Layer 1 (e.g. `*_at` → TIMESTAMPTZ, `*_id` → BIGINT, `*_amount` →
NUMERIC(18,4)). The system overrides the raw inferred type with the semantically
correct PostgreSQL type — still rule-based, no LLM.

**Why this matters:** Shows the system understands naming intent, not just value
types. A field called `activated_at` containing a string should be `TIMESTAMPTZ`,
not `TEXT`.

**Payload — D3a (timestamp + monetary override on tenants):**
```json
{
  "table": "tenants",
  "payload": {
    "company_name": "Semantica Inc",
    "domain": "semantica.example",
    "billing_email": "finance@semantica.example",
    "plan_tier": "growth",
    "account_status": "active",
    "created_at": "2026-09-24T11:00:00Z",
    "updated_at": "2026-09-24T11:00:00Z",
    "activated_at": "2026-09-24T11:00:00Z",
    "annual_fee": 12000.00
  }
}
```

**Expected trace:**
- Inspector → `activated_at: NEW_SCALAR` (raw TEXT), `annual_fee: NEW_SCALAR` (raw DOUBLE PRECISION)
- Semantic → Layer 1: `activated_at` matches `*_at` → override to TIMESTAMPTZ; `annual_fee` matches `*_fee` → override to NUMERIC(18,4)
- DDL → `ADD COLUMN activated_at TIMESTAMPTZ`, `ADD COLUMN annual_fee NUMERIC(18,4)` (rule-based with overrides)
- Validation → passes
- Execution → INSERT succeeds
- **Terminal: SUCCESS**

---

**Payload — D3b (ID + count override on events):**
```json
{
  "table": "events",
  "payload": {
    "user_id": 3,
    "tenant_id": 1,
    "event_type": "page_view",
    "occurred_at": "2026-09-24T11:15:00Z",
    "session_id": 9001,
    "ip_address": "10.0.0.5",
    "platform": "web",
    "device_id": 77001,
    "retry_count": 0
  }
}
```

**Expected trace:**
- Inspector → `device_id: NEW_SCALAR` (raw BIGINT), `retry_count: NEW_SCALAR` (raw BIGINT)
- Semantic → Layer 1: `device_id` matches `*_id` → BIGINT confirmed; `retry_count` matches `*_count` → BIGINT confirmed
- DDL → `ADD COLUMN device_id BIGINT`, `ADD COLUMN retry_count BIGINT`
- Execution → INSERT succeeds
- **Terminal: SUCCESS**

---

### Scenario D4 — NEW_NESTED (Nested Object or Array)

**What it demonstrates:** A payload key contains a nested JSON object or array.
The Inspector classifies this as `NEW_NESTED`. The full semantic pipeline runs
(all 3 layers), and the LLM is called with RAG context to propose a single JSONB
column with the payload key's name.

**Why this matters:** Nested data is the hardest schema problem to handle
automatically. The system uses past decisions (from pgvector memory) as
few-shot examples when prompting the LLM, so it improves over time.

**Payload — D4a (nested object → LLM proposes JSONB):**
```json
{
  "table": "tenants",
  "payload": {
    "company_name": "Nestify Corp",
    "domain": "nestify.example",
    "billing_email": "tech@nestify.example",
    "plan_tier": "enterprise",
    "account_status": "active",
    "created_at": "2026-09-24T12:00:00Z",
    "updated_at": "2026-09-24T12:00:00Z",
    "billing_address": {
      "street": "100 Market St",
      "city": "San Francisco",
      "state": "CA",
      "zip": "94105",
      "country": "US"
    }
  }
}
```

**Expected trace:**
- Inspector → `billing_address: NEW_NESTED` (value is dict → JSONB inferred)
- Semantic → all 3 layers run: Layer 1 (no match), Layer 2 (RAG retrieves similar past nested events), Layer 3 (cross-table hints)
- DDL → LLM called with RAG context → proposes `ADD COLUMN billing_address JSONB`
- Validation → passes (LLM output checked through all 3 validation stages)
- Execution → INSERT succeeds
- Memory → `llm_generated: true` recorded in schema_migration_log
- **Terminal: SUCCESS**

---

**Payload — D4b (array of events → Layer 1 JSONB override):**
```json
{
  "table": "tenants",
  "payload": {
    "company_name": "Arrayco",
    "domain": "arrayco.example",
    "billing_email": "eng@arrayco.example",
    "plan_tier": "starter",
    "account_status": "active",
    "created_at": "2026-09-24T12:30:00Z",
    "updated_at": "2026-09-24T12:30:00Z",
    "feature_events": [
      {"feature": "dark_mode", "enabled_at": "2026-09-01T00:00:00Z"},
      {"feature": "api_access", "enabled_at": "2026-09-15T00:00:00Z"}
    ]
  }
}
```

**Expected trace:**
- Inspector → `feature_events: NEW_NESTED` (value is list)
- Semantic → Layer 1: `feature_events` matches `*_events` → JSONB override applied before LLM
- DDL → LLM called (NEW_NESTED always uses LLM) → `ADD COLUMN feature_events JSONB`
- Validation → passes
- Execution → INSERT succeeds
- **Terminal: SUCCESS**

---

### Scenario D5 — TYPE_WIDENING (Safe Type Promotion)

**What it demonstrates:** A column already exists in the schema but cannot hold the
incoming value, and a wider type can. The system recognises this as a safe widening
(e.g. `INTEGER → BIGINT`, `VARCHAR → TEXT`) and automatically generates an
`ALTER COLUMN TYPE` statement. No LLM call needed. A value that fits never changes
the column.

**Why this matters:** As data grows, integer columns overflow and varchar columns
get too short. The system handles this invisibly without human intervention.

**Payload — D5a (more decimals than the column has, on subscriptions):**
```json
{
  "table": "subscriptions",
  "payload": {
    "tenant_id": 1,
    "plan_name": "Enterprise Plus",
    "status": "active",
    "billing_cycle": "annual",
    "plan_amount": 9999.12345,
    "started_at": "2026-09-24T13:00:00Z",
    "renews_at": "2027-09-24T13:00:00Z"
  }
}
```

> Note: `plan_amount` is `NUMERIC(18,4)` and the value has five decimals. With
> `9999.00` the value fits and nothing is altered. The column is widened once; to
> repeat the demo, use a fresh table.

**Expected trace:**
- Inspector → `plan_amount: TYPE_WIDENING`
- Semantic → skipped (TYPE_WIDENING does not require semantic analysis)
- DDL → `ALTER TABLE subscriptions ALTER COLUMN plan_amount TYPE NUMERIC` (rule-based)
- Validation → passes
- Execution → DDL committed, INSERT succeeds
- **Terminal: SUCCESS**

---

**Payload — D5b (VARCHAR to TEXT widening on tenants via legacy_crm_id):**
```json
{
  "table": "tenants",
  "payload": {
    "company_name": "Widenco",
    "domain": "widenco.example",
    "billing_email": "admin@widenco.example",
    "plan_tier": "growth",
    "account_status": "active",
    "created_at": "2026-09-24T13:30:00Z",
    "updated_at": "2026-09-24T13:30:00Z",
    "legacy_crm_id": "This is a very long CRM identifier string that exceeds varchar limits and needs widening to TEXT type"
  }
}
```

**Expected trace:**
- Inspector → `legacy_crm_id: TYPE_WIDENING` (100 characters into `VARCHAR(64)` → `TEXT` — safe widening)
- DDL → `ALTER TABLE tenants ALTER COLUMN legacy_crm_id TYPE TEXT` (rule-based)
- Validation → passes all 3 checks
- Execution → DDL committed, INSERT succeeds
- **Terminal: SUCCESS**

---

### Scenario D6 — TYPE_CONFLICT (Incompatible Type Change)

**What it demonstrates:** A column exists with an incompatible type — for example,
a `BIGINT` column receives the string `"unknown"`. This cannot be safely widened. The
full semantic pipeline runs, and the LLM proposes a resolution (typically adding a
widening to TEXT). The proposal is recorded for human review and not
executed; the payload is kept in the dead-letter queue. (A string that holds a whole
number, such as `"42"`, fits the column and is simply stored.)

**Why this matters:** Prevents silent data corruption. The system never automatically
narrows a type or drops data. It flags the conflict and waits for a human decision
visible in the Review Queue.

**Payload — D6a (string into a BIGINT column on users):**
```json
{
  "table": "users",
  "payload": {
    "tenant_id": 1,
    "full_name": "Conflict Test User",
    "email": "conflict@test.example",
    "role": "member",
    "account_status": "active",
    "email_verified": false,
    "login_count": "unknown",
    "created_at": "2026-09-24T14:00:00Z",
    "updated_at": "2026-09-24T14:00:00Z"
  }
}
```

**Expected trace:**
- Inspector → `login_count: TYPE_CONFLICT` (existing `bigint`, incoming `TEXT`)
- Semantic → all 3 layers run
- DDL → LLM proposes resolution (e.g. `ALTER TABLE users ALTER COLUMN login_count TYPE TEXT`) — `requires_human_review: true`
- Validation → passes
- Execution → proposal logged with `status: PENDING_REVIEW` in schema_migration_log; no DDL and no INSERT is executed
- Review Queue → entry appears under Pending Migrations, and the payload under Unresolved DLQ (`TYPE_CONFLICT`)
- **Terminal: DLQ**
- Send it again → DLQ without an LLM call, because a proposal for `login_count` is already waiting

---

**Payload — D6b (string into a NUMERIC column on invoices):**
```json
{
  "table": "invoices",
  "payload": {
    "subscription_id": 1,
    "tenant_id": 1,
    "amount_due": "TBD",
    "status": "draft",
    "issued_at": "2026-09-24T14:30:00Z",
    "due_at": "2026-10-24T14:30:00Z"
  }
}
```

**Expected trace:**
- Inspector → `amount_due: TYPE_CONFLICT` (existing `double precision`, incoming `TEXT`)
- Semantic → runs (conflict triggers full pipeline)
- DDL → LLM proposes widening to TEXT — `requires_human_review: true`
- Validation → passes
- Execution → proposal logged as `PENDING_REVIEW`; no DDL and no INSERT is executed, so healing never runs
- **Terminal: DLQ**

---

## SECTION 2 — Outcome Scenarios

---

### Scenario O1 — SUCCESS (Clean, No Drift)

**What it demonstrates:** The happy path. Payload matches schema, INSERT succeeds,
Memory Agent writes to pgvector, HTTP 200 returned immediately.

**Payload — O1a (events table, all known columns):**
```json
{
  "table": "events",
  "payload": {
    "user_id": 2,
    "tenant_id": 1,
    "event_type": "button_click",
    "occurred_at": "2026-09-24T15:00:00Z",
    "session_id": 8800,
    "ip_address": "192.168.1.10",
    "platform": "mobile"
  }
}
```

**Expected outcome:**
- All 7 nodes run, Semantic and DDL skipped
- INSERT executes with parameterised values — no string interpolation
- `schema_migration_log` not written (no drift)
- `vector_drift_memory` gets a SCHEMA_SNAPSHOT and DRIFT_EVENT (NO_DRIFT)
- **Terminal: SUCCESS**

---

**Payload — O1b (invoices table, all known columns):**
```json
{
  "table": "invoices",
  "payload": {
    "subscription_id": 2,
    "tenant_id": 2,
    "amount_due": 299.00,
    "status": "paid",
    "issued_at": "2026-09-24T15:15:00Z",
    "due_at": "2026-10-24T15:15:00Z",
    "paid_at": "2026-09-24T15:20:00Z",
    "payment_method": "stripe"
  }
}
```

**Expected outcome:**
- NO_DRIFT across all columns
- Direct INSERT
- **Terminal: SUCCESS**

---

### Scenario O2 — SUCCESS (After Schema Migration)

**What it demonstrates:** A new column is introduced, the system migrates the
schema automatically, then inserts the record in the same request. End-to-end
in a single HTTP call — no manual `ALTER TABLE` required.

**Payload — O2a (new column on subscriptions):**
```json
{
  "table": "subscriptions",
  "payload": {
    "tenant_id": 1,
    "plan_name": "Pro",
    "status": "active",
    "billing_cycle": "monthly",
    "plan_amount": 49.99,
    "started_at": "2026-09-24T16:00:00Z",
    "renews_at": "2026-10-24T16:00:00Z",
    "discount_code": "LAUNCH20"
  }
}
```

**Expected outcome:**
- Inspector → `discount_code: NEW_SCALAR` (TEXT)
- DDL → `ALTER TABLE subscriptions ADD COLUMN discount_code TEXT`
- Validation → passes
- Execution → DDL committed, INSERT succeeds in the same request
- Explorer & History tab shows new migration entry
- **Terminal: SUCCESS**

---

**Payload — O2b (Layer 1 override — timestamp column on events):**
```json
{
  "table": "events",
  "payload": {
    "user_id": 4,
    "tenant_id": 2,
    "event_type": "checkout",
    "occurred_at": "2026-09-24T16:30:00Z",
    "session_id": 9100,
    "ip_address": "10.0.1.1",
    "platform": "web",
    "completed_at": "2026-09-24T16:31:00Z"
  }
}
```

**Expected outcome:**
- Inspector → `completed_at: NEW_SCALAR` (raw TEXT from string value)
- Semantic → Layer 1: `completed_at` matches `*_at` → override to TIMESTAMPTZ
- DDL → `ALTER TABLE events ADD COLUMN completed_at TIMESTAMPTZ`
- Execution → INSERT succeeds
- **Terminal: SUCCESS**

---

### Scenario O3 — PENDING_REVIEW (Type Conflict Flagged for Human Review)

**What it demonstrates:** The system detects a type conflict and the LLM generates a
resolution DDL. It is **not** applied to the schema: it is recorded as
`PENDING_REVIEW` in `schema_migration_log` and appears in the Review Queue
dashboard page. Approving it there, or with `driftengine migrations approve <id>`, runs
the change; rejecting it runs nothing.

**Payload — O3a (string into BIGINT on users):**
```json
{
  "table": "users",
  "payload": {
    "tenant_id": 2,
    "full_name": "Review Test",
    "email": "review@test-io.example",
    "role": "viewer",
    "account_status": "active",
    "email_verified": true,
    "login_count": "N/A",
    "created_at": "2026-09-24T17:00:00Z",
    "updated_at": "2026-09-24T17:00:00Z"
  }
}
```

**Expected outcome:**
- Inspector → `login_count: TYPE_CONFLICT`
- LLM proposes a resolution — `requires_human_review: true`
- DDL not executed, `schema_migration_log.status = PENDING_REVIEW`
- Review Queue page shows the entry under "Pending Migrations"
- Overview stat card "Pending Review" increments (not if D6a already left a proposal
  for `login_count` waiting: then the payload is dead-lettered without a new one)
- **Terminal: DLQ** (the payload is kept under "Unresolved DLQ")

**After the demo:** Navigate to Review Queue → click Reject → enter a name →
the entry leaves the queue as ROLLED_BACK. Stat card resets. Later conflicts on the column
are dead-lettered without a new proposal. Or click Approve: the column becomes `TEXT`, and
the same payload succeeds when it is sent again. Either way the first payload stays in the
dead-letter queue until it is marked resolved.

---

**Payload — O3b (string into NUMERIC on subscriptions):**
```json
{
  "table": "subscriptions",
  "payload": {
    "tenant_id": 1,
    "plan_name": "Conflict Plan",
    "status": "active",
    "billing_cycle": "annual",
    "plan_amount": "negotiated",
    "started_at": "2026-09-24T17:30:00Z",
    "renews_at": "2027-09-24T17:30:00Z"
  }
}
```

**Expected outcome:**
- `plan_amount` is `numeric` in DB, `"negotiated"` infers TEXT → `TYPE_CONFLICT`
- LLM-generated DDL flagged for review
- Entry visible in Review Queue
- **Terminal: DLQ**

---

### Scenario O4 — DLQ (Dead-Letter Queue — Max Retries Exhausted)

**What it demonstrates:** An INSERT failure that the self-healing loop cannot
resolve. The Healing Agent retries up to 3 times, using pgvector RAG to retrieve
similar past failures as context for the LLM rewrite. After exhausting retries,
the original payload is preserved in `dlq_ingestion_failures` — zero data loss.

**Why this matters:** No payload is ever silently dropped. The DLQ entry contains
the full error, traceback, all retry SQLs, and the RAG context used — making
manual diagnosis straightforward.

**Setup:** a value of the wrong type never reaches the INSERT (see D6), so add a rule
that the inspector does not know about:

```sql
ALTER TABLE users ADD CONSTRAINT demo_login_count CHECK (login_count >= 0);
```

**Payload — O4a (value that breaks a CHECK constraint — users):**
```json
{
  "table": "users",
  "payload": {
    "tenant_id": 1,
    "full_name": "DLQ Demo User",
    "email": "dlq@demo.example",
    "role": "member",
    "account_status": "active",
    "email_verified": false,
    "login_count": -1,
    "created_at": "2026-09-24T18:00:00Z",
    "updated_at": "2026-09-24T18:00:00Z"
  }
}
```

**Expected outcome:**
- Inspector → `NO_DRIFT` (`-1` fits the integer column), INSERT fails at DB level
- Healing Agent embeds the error, retrieves top-3 similar DLQ records from pgvector
- LLM rewrites INSERT up to 3×
- All rewrites fail: one that keeps `-1` breaks the constraint, and one that changes it is
  rolled back because the row does not hold the payload's value
- Payload written to `dlq_ingestion_failures` with `failure_reason: MAX_RETRIES_EXCEEDED`,
  `retry_count: 3` and `rag_context_used`
- Review Queue shows DLQ entry under "Unresolved DLQ"
- **Terminal: DLQ**

**Clean up:** `ALTER TABLE users DROP CONSTRAINT demo_login_count;`

**After the demo:** Navigate to Review Queue → "Unresolved DLQ" column → click
Mark Resolved → enter name → entry removed from queue. `dlq_count` stat resets.

---

### Scenario O5 — Self-Healing (INSERT Failure → Retry → SUCCESS)

**What it demonstrates:** An INSERT fails due to a runtime error (not a type
conflict), the Healing Agent retrieves similar past failures from pgvector,
rewrites the SQL with LLM assistance, and succeeds on a retry — all within the
same HTTP request.

**Why this matters:** Shows the system is truly self-healing, not just
self-diagnosing. The pgvector memory makes each retry smarter than the last.

**Payload — O5a (a required column is missing — users):**
```json
{
  "table": "users",
  "payload": {
    "tenant_id": 1,
    "full_name": "Heal Demo User",
    "email": "heal@demo.example",
    "role": "member",
    "account_status": "active",
    "email_verified": true,
    "login_count": 0,
    "created_at": "2026-09-24T19:00:00Z"
  }
}
```

**Expected outcome:**
- Inspector → `NO_DRIFT`
- INSERT fails — `updated_at` is `NOT NULL` and has no default
- Healing begins: embeds error, retrieves RAG context
- LLM rewrites the INSERT, e.g. with `now()` for `updated_at`. A rewrite is kept only if
  every value ends up in the column of its own key
- If rewrite succeeds → **Terminal: SUCCESS**
- If all retries fail → **Terminal: DLQ**
- Either way, Execution Trace shows all heal attempts and last rewritten SQL

---

**Payload — O5b (concurrent-safe retry — same table, second request):**
```json
{
  "table": "orders_heal_test",
  "payload": {
    "order_id": 1003,
    "customer_email": "heal3@test.example",
    "total_amount": 49.99,
    "placed_at": "2026-09-24T19:10:00Z"
  }
}
```

**Expected outcome:**
- Inspector re-runs after FCFS lock acquired
- Finds schema already adapted by prior request
- NO_DRIFT → direct INSERT
- **Terminal: SUCCESS**
- Demonstrates FCFS concurrency queue: second request re-inspects schema
  after the lock is released and avoids redundant DDL

---

## SECTION 3 — System Features to Show on Dashboard

After running the payloads above, walk through each dashboard page:

### Overview Page (`/`)
- Health panel — green badges for API and Database
- Stat cards — Total Migrations, Pending Review, DLQ Records, Vector Memory
- "Jump to database" dropdown → navigates to Explorer

### Explorer & History (`/explorer`)
- Select `etl_db` → select `tenants`
- **Schema tab** — colour-coded type badges (blue = bigint, violet = timestamptz, green = text)
- Column ordinal numbers, nullable indicators, defaults
- Sample Data section — 2 live rows from the table
- **Migration History tab** — vertical timeline with coloured dots per drift type
- Hover over any DDL block to reveal Copy button

### Payload Tester (`/tester`)
- Example library → expand → pick a category → click an example → textarea auto-fills
- Send payload → spinner → result panel
- **Execution Trace** — 7 nodes, each collapsible, showing exactly what the graph decided
- Schema Changes Applied section — shows `+` prefixed DDL statements after a drift

### Review Queue (`/review`)
- Two-column layout — Pending Migrations (left) | Unresolved DLQ (right)
- Amber badge on sidebar showing total count
- Pagination — 10 entries per column
- Click Approve → modal with name input → toast confirmation (disabled for a change that has not been run)
- Click Reject → amber warning about no auto-rollback
- Click Mark Resolved on DLQ entry → entry disappears

### Analysis (`/analysis`)
- Select `etl_db` + all tables → click Run Analysis
- Gemini analyses full system state: migrations, DLQ, semantic graph, stale columns
- Result renders as formatted prose (headings, bullets, code)
- History persists in `dashboard_db` — visible after page refresh

---

## Quick Reference — curl Commands

All payloads can also be sent directly from terminal without the UI:

```bash
# Health check
curl -s http://localhost:8000/dashboard/health | python3 -m json.tool

# Send a payload
curl -s -X POST http://localhost:8000/ingest/sync \
  -H "Content-Type: application/json" \
  -d '{"table": "events", "payload": {"user_id": 1, "tenant_id": 1, "event_type": "demo", "occurred_at": "2026-09-24T20:00:00Z", "session_id": 1, "ip_address": "127.0.0.1", "platform": "web"}}' \
  | python3 -m json.tool

# View review queue
curl -s http://localhost:8000/dashboard/review/pending | python3 -m json.tool

# View stats
curl -s http://localhost:8000/dashboard/stats | python3 -m json.tool
```

---

## Starting the System

```bash
# 1. PostgreSQL and Redis
docker compose -p driftengine up -d db redis

# 2. The API and the worker, each in its own terminal
uvicorn app.main:app --port 8000
python -m app.workers.worker_manager

# 3. The dashboard
cd dashboard && npm run dev

# Open: http://localhost:9999
```

---

*All data flows through `etl_db`. Dashboard metadata (analysis history) is stored
in `dashboard_db`. No external database service is required.*

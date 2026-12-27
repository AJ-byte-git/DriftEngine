# SCENARIO_TESTS.md — Live Scenario Automation Guide
## Autonomous Schema Drift & ETL Migration Engine

> Agent-executable end-to-end scenario tests against the live Docker stack.
> Run AFTER all 4 pytest layers pass. Docker stack must be running before starting.
> Stop on first failure. Report. Wait for developer instruction before continuing.
> Do not clean up test data after runs — leave all DB state for manual inspection.

---

## Table of Contents

- [Pre-Flight Checks](#pre-flight-checks)
- [Embedding Pre-Flight](#embedding-pre-flight)
- [How To Run](#how-to-run)
- [Scenario 1 — Initial Table Bootstrap](#scenario-1--initial-table-bootstrap)
- [Scenario 2 — No Drift Direct INSERT](#scenario-2--no-drift-direct-insert)
- [Scenario 3 — Scalar Drift with Layer 1 Override](#scenario-3--scalar-drift-with-layer-1-override)
- [Scenario 4 — Nested Object JSONB via LLM](#scenario-4--nested-object-jsonb-via-llm)
- [Scenario 5 — Type Conflict DLQ](#scenario-5--type-conflict-dlq)
- [Scenario 6 — Cross-Table Bootstrap and FK Hint](#scenario-6--cross-table-bootstrap-and-fk-hint)
- [Scenario 7 — Full Audit Trail Verification](#scenario-7--full-audit-trail-verification)
- [Report Format](#report-format)
- [Handoff Entry Template](#handoff-entry-template)

---

## Pre-Flight Checks

Run every check in this section before executing any scenario.
If any check fails — stop, do not run scenarios, report the failure immediately.

### Check 1 — Docker stack is up and healthy

```bash
docker compose ps
```

**Pass condition:** Both `db` and `app` services show status `running` or `healthy`.
If either shows `exited`, `starting`, or `unhealthy`:

```bash
docker compose logs app worker --tail=50
docker compose logs db --tail=30
```

Paste logs to developer session. Do not proceed.

### Check 2 — FastAPI health endpoint

```bash
curl -s http://localhost:8000/health
```

**Pass condition:** Response is `{"status":"ok"}` or equivalent non-error JSON.
If connection refused or non-200 — paste output to developer session. Do not proceed.

### Check 3 — Database reachable and system tables exist

```bash
docker compose exec db psql -U postgres -d etl_db -c "\dt"
```

**Pass condition:** Output lists all 6 system tables:
- `schema_migration_log`
- `dlq_ingestion_failures`
- `column_presence_log`
- `vector_drift_memory`
- `vector_semantic_graph`
- `column_presence_log`

If any table is missing — metadata bootstrap did not run on startup.
Restart the app container and check again:

```bash
docker compose restart app worker
sleep 5
docker compose exec db psql -U postgres -d etl_db -c "\dt"
```

If tables still missing — paste output to developer session. Do not proceed.

### Check 4 — pgvector extension active

```bash
docker compose exec db psql -U postgres -d etl_db \
  -c "SELECT extname, extversion FROM pg_extension WHERE extname = 'vector';"
```

**Pass condition:** One row returned with `extname = vector`.
If no rows — paste to developer session. Do not proceed.

### Check 5 — No leftover test tables from a previous run

```bash
docker compose exec db psql -U postgres -d etl_db \
  -c "SELECT tablename FROM pg_tables WHERE schemaname = 'public' AND tablename IN ('orders','customers');"
```

**If rows are returned:** Tables from a previous run exist. Ask the developer whether to proceed with existing data or wait for manual cleanup. Do not proceed until confirmed.

**If no rows:** Clean state confirmed. Proceed.

---

## Embedding Pre-Flight

Gemini `gemini-embedding-001` is the only embedding provider (no local fallback).
Confirm it is reachable before running scenarios — MemoryAgent depends on it for every pgvector write.

### Check 6 — Gemini embedding reachable from container

```bash
docker compose exec app python -c "
import asyncio
from app.semantic.embeddings import embed

async def check():
    vector, model = await embed('pre-flight embedding check')
    print(f'Model: {model}')
    print(f'Vector length: {len(vector)}')
    print(f'First 3 values: {vector[:3]}')
    if model != 'gemini':
        print('WARNING: Not using Gemini — check API key and connectivity')
    if len(vector) != 768:
        print(f'ERROR: Expected 768 dimensions, got {len(vector)}')
    else:
        print('Embedding pre-flight: PASS')

asyncio.run(check())
"
```

**Pass condition:**
- `Model: gemini`
- `Vector length: 768`
- No error or exception

**If model is not `gemini`:** Do not proceed. Paste full output to developer session.
**If 429 error from Gemini:** Wait 60 seconds, retry once. If still 429 — paste to developer session.
**If any other exception:** Paste full traceback to developer session. Do not proceed.

---

## How To Run

Execute scenarios **in order**. Each scenario depends on the DB state left by the previous one.

After each scenario:
1. Run the DB verification commands for that scenario
2. Evaluate all assertions (strict — see each scenario's assertion table)
3. If all assertions pass — mark scenario PASS, continue to next
4. If any assertion fails — mark scenario FAIL, write report, stop, wait for developer instruction

**Do not skip a failed scenario and continue to the next one.**

Record results as you go — you will need them for the report and HANDOFF entry at the end.

---

## Scenario 1 — Initial Table Bootstrap

**What this tests:** First payload for a non-existent table. System bootstraps `orders` table, detects all keys as `NEW_SCALAR`, applies Layer 1 overrides, generates rule-based DDL for all 3 columns, inserts data. No LLM call. MemoryAgent writes to pgvector.

**LLM called:** No
**Embedding called:** Yes (MemoryAgent writes drift events + schema snapshot)

### Step 1 — Send payload

```bash
curl -s -X POST http://localhost:8000/ingest/sync \
  -H "Content-Type: application/json" \
  -d '{
    "table": "orders",
    "payload": {
      "order_id": 1001,
      "amount": 49.99,
      "customer_id": 42
    }
  }' | python3 -m json.tool
```

**Expected HTTP response:**
```json
{
  "terminal_status": "SUCCESS",
  "terminal_reason": null
}
```

### Step 2 — DB Verification

Run each query and record the output:

```bash
# V1 — Table was created and columns exist
docker compose exec db psql -U postgres -d etl_db -c "\d orders"
```

```bash
# V2 — Data was inserted
docker compose exec db psql -U postgres -d etl_db \
  -c "SELECT * FROM orders;"
```

```bash
# V3 — DDL audit log entries
docker compose exec db psql -U postgres -d etl_db \
  -c "SELECT table_name, ddl_statement, drift_type, llm_generated, semantic_note
      FROM schema_migration_log
      ORDER BY applied_at;"
```

```bash
# V4 — pgvector memory written
docker compose exec db psql -U postgres -d etl_db \
  -c "SELECT record_type, content FROM vector_drift_memory ORDER BY created_at;"
```

### Step 3 — Assert

| # | Assertion | How to verify | Pass condition |
|---|---|---|---|
| 1.1 | HTTP response is SUCCESS | Step 1 output | `terminal_status == "SUCCESS"` |
| 1.2 | `orders` table exists | V1 output | Table definition printed, no error |
| 1.3 | `order_id` column type is `BIGINT` | V1 output | `order_id bigint` in column list |
| 1.4 | `amount` column type is `NUMERIC(18,4)` | V1 output | `amount numeric(18,4)` in column list |
| 1.5 | `customer_id` column type is `BIGINT` | V1 output | `customer_id bigint` in column list |
| 1.6 | Row with `order_id=1001` exists in `orders` | V2 output | One row, correct values |
| 1.7 | 3 entries in `schema_migration_log` | V3 output | 3 rows, one per column added |
| 1.8 | `llm_generated` is false for all 3 entries | V3 output | All 3 rows have `llm_generated = f` |
| 1.9 | `semantic_note` contains Layer 1 mention | V3 output | At least one row has non-null `semantic_note` referencing `_id` or `_amount` pattern |
| 1.10 | `vector_drift_memory` has entries | V4 output | At least 3 `DRIFT_EVENT` rows + 1 `SCHEMA_SNAPSHOT` row |

**If any assertion fails:** Record which assertion number failed and what the actual output was. Write report. Stop. Paste to developer session.

---

## Scenario 2 — No Drift Direct INSERT

**What this tests:** Same keys, same types as Scenario 1. Inspector detects `NO_DRIFT` for all keys. Graph routes directly to ExecutionAgent — no DDL, no LLM, no SemanticAgent. MemoryAgent still runs.

**LLM called:** No
**Embedding called:** Yes (MemoryAgent — but no new drift events, only schema snapshot update)

### Step 1 — Send payload

```bash
curl -s -X POST http://localhost:8000/ingest/sync \
  -H "Content-Type: application/json" \
  -d '{
    "table": "orders",
    "payload": {
      "order_id": 1002,
      "amount": 29.99,
      "customer_id": 43
    }
  }' | python3 -m json.tool
```

**Expected HTTP response:**
```json
{
  "terminal_status": "SUCCESS",
  "terminal_reason": null
}
```

### Step 2 — DB Verification

```bash
# V1 — Row count increased to 2
docker compose exec db psql -U postgres -d etl_db \
  -c "SELECT COUNT(*) FROM orders;"
```

```bash
# V2 — No new schema_migration_log entries since Scenario 1
docker compose exec db psql -U postgres -d etl_db \
  -c "SELECT COUNT(*) FROM schema_migration_log;"
```

```bash
# V3 — Both rows present
docker compose exec db psql -U postgres -d etl_db \
  -c "SELECT order_id, amount, customer_id FROM orders ORDER BY order_id;"
```

### Step 3 — Assert

| # | Assertion | How to verify | Pass condition |
|---|---|---|---|
| 2.1 | HTTP response is SUCCESS | Step 1 output | `terminal_status == "SUCCESS"` |
| 2.2 | `orders` row count is 2 | V1 output | `count = 2` |
| 2.3 | `schema_migration_log` count unchanged from Scenario 1 | V2 output | Still 3 rows — no new DDL was generated |
| 2.4 | Both rows present with correct values | V3 output | `order_id 1001` and `order_id 1002` both visible |

**If any assertion fails:** Record failure. Write report. Stop. Paste to developer session.

---

## Scenario 3 — Scalar Drift with Layer 1 Override

**What this tests:** Two new scalar keys. `discount_code` has no Layer 1 pattern — raw inference to `TEXT`. `shipped_at` matches `*_at` pattern — Layer 1 overrides to `TIMESTAMPTZ`. Both handled rule-based, no LLM.

**LLM called:** No
**Embedding called:** Yes

### Step 1 — Send payload

```bash
curl -s -X POST http://localhost:8000/ingest/sync \
  -H "Content-Type: application/json" \
  -d '{
    "table": "orders",
    "payload": {
      "order_id": 1003,
      "amount": 59.99,
      "customer_id": 44,
      "discount_code": "SUMMER10",
      "shipped_at": "2026-09-19T10:00:00Z"
    }
  }' | python3 -m json.tool
```

**Expected HTTP response:**
```json
{
  "terminal_status": "SUCCESS",
  "terminal_reason": null
}
```

### Step 2 — DB Verification

```bash
# V1 — New columns added with correct types
docker compose exec db psql -U postgres -d etl_db -c "\d orders"
```

```bash
# V2 — Row 1003 inserted with new field values
docker compose exec db psql -U postgres -d etl_db \
  -c "SELECT order_id, discount_code, shipped_at FROM orders WHERE order_id = 1003;"
```

```bash
# V3 — Two new schema_migration_log entries (one per new column)
docker compose exec db psql -U postgres -d etl_db \
  -c "SELECT ddl_statement, drift_type, llm_generated, semantic_note
      FROM schema_migration_log
      WHERE ddl_statement LIKE '%discount_code%'
         OR ddl_statement LIKE '%shipped_at%'
      ORDER BY applied_at;"
```

```bash
# V4 — schema_migration_log total is now 5
docker compose exec db psql -U postgres -d etl_db \
  -c "SELECT COUNT(*) FROM schema_migration_log;"
```

### Step 3 — Assert

| # | Assertion | How to verify | Pass condition |
|---|---|---|---|
| 3.1 | HTTP response is SUCCESS | Step 1 output | `terminal_status == "SUCCESS"` |
| 3.2 | `discount_code` column type is `TEXT` | V1 output | `discount_code text` in column list |
| 3.3 | `shipped_at` column type is `TIMESTAMPTZ` | V1 output | `shipped_at timestamp with time zone` in column list — NOT `text` |
| 3.4 | Row 1003 has correct `discount_code` value | V2 output | `SUMMER10` in result |
| 3.5 | Row 1003 has non-null `shipped_at` | V2 output | Timestamp value present, not null |
| 3.6 | `llm_generated` false for both new columns | V3 output | Both new entries have `llm_generated = f` |
| 3.7 | `semantic_note` on `shipped_at` entry mentions Layer 1 | V3 output | Non-null `semantic_note` on `shipped_at` row referencing `_at` pattern |
| 3.8 | Total `schema_migration_log` count is 5 | V4 output | `count = 5` |

**If any assertion fails:** Record failure. Write report. Stop. Paste to developer session.

---

## Scenario 4 — Nested Object JSONB via LLM

**What this tests:** New key `shipping_updates` is a JSON array — `NEW_NESTED` drift type. SemanticAgent runs all 3 layers. Layer 1 matches `*_updates` → JSONB. LLM called with RAG context. Groq (`qwen/qwen3.8-27b`) proposes `ADD COLUMN shipping_updates JSONB`. ValidationAgent clears it. Column added. Data inserted. `llm_generated: true` in log.

**LLM called:** Yes — Groq (`qwen/qwen3.8-27b`)
**Embedding called:** Yes — both for RAG retrieval (SemanticAgent) and memory write (MemoryAgent)

### Step 1 — Send payload

```bash
curl -s -X POST http://localhost:8000/ingest/sync \
  -H "Content-Type: application/json" \
  -d '{
    "table": "orders",
    "payload": {
      "order_id": 1004,
      "amount": 79.00,
      "customer_id": 45,
      "shipping_updates": [
        {"status": "shipped", "timestamp": "2026-09-19T10:00:00Z"},
        {"status": "out_for_delivery", "timestamp": "2026-09-19T14:00:00Z"}
      ]
    }
  }' | python3 -m json.tool
```

**Expected HTTP response:**
```json
{
  "terminal_status": "SUCCESS",
  "terminal_reason": null
}
```

**Note:** This call may take 3–8 seconds — LLM call + embedding calls. Normal.

### Step 2 — DB Verification

```bash
# V1 — JSONB column added
docker compose exec db psql -U postgres -d etl_db -c "\d orders"
```

```bash
# V2 — JSONB data stored correctly
docker compose exec db psql -U postgres -d etl_db \
  -c "SELECT order_id, shipping_updates FROM orders WHERE order_id = 1004;"
```

```bash
# V3 — schema_migration_log entry with llm_generated true
docker compose exec db psql -U postgres -d etl_db \
  -c "SELECT ddl_statement, drift_type, llm_generated, rag_context_used, semantic_note
      FROM schema_migration_log
      WHERE ddl_statement LIKE '%shipping_updates%';"
```

```bash
# V4 — VALIDATED_DDL record in vector_drift_memory
docker compose exec db psql -U postgres -d etl_db \
  -c "SELECT record_type, content FROM vector_drift_memory
      WHERE content LIKE '%shipping_updates%'
      ORDER BY created_at;"
```

### Step 3 — Assert

| # | Assertion | How to verify | Pass condition |
|---|---|---|---|
| 4.1 | HTTP response is SUCCESS | Step 1 output | `terminal_status == "SUCCESS"` |
| 4.2 | `shipping_updates` column type is `JSONB` | V1 output | `shipping_updates jsonb` in column list |
| 4.3 | Row 1004 has full JSON array in `shipping_updates` | V2 output | Both status objects present in the stored value |
| 4.4 | `llm_generated` is true | V3 output | `llm_generated = t` |
| 4.5 | `drift_type` is `LLM_GENERATED` or `JSONB_FALLBACK` | V3 output | Either label acceptable |
| 4.6 | `rag_context_used` is non-null | V3 output | JSON value present (may be empty array `[]` on first run — that is acceptable) |
| 4.7 | `VALIDATED_DDL` record exists in `vector_drift_memory` | V4 output | At least one row with `record_type = VALIDATED_DDL` mentioning `shipping_updates` |

**If any assertion fails:** Record failure. Write report. Stop. Paste to developer session.

**Specific failure: Groq 429:**
```bash
docker compose logs app worker --tail=30 | grep -i "429\|rate.limit\|groq"
```
If 429 seen — wait 60 seconds, retry Step 1 once. If still failing — report to developer session.

---

## Scenario 5 — Type Conflict DLQ

**What this tests:** `amount` column exists as `NUMERIC(18,4)`. Incoming payload sends `"amount": "pending"` — a string. Inspector detects `TYPE_CONFLICT`. SemanticAgent + LLM run. `requires_human_review: True`. The proposal is logged as `PENDING_REVIEW` and not executed. Payload routed to `dlq_ingestion_failures`. Row NOT inserted into `orders`, and the columns of `orders` do not change.

**Expected terminal status:** `DLQ`. (If the LLM's proposal fails validation, the status is still `DLQ` and the payload is dead-lettered, but no `PENDING_REVIEW` entry is logged and `terminal_reason` says `Validation failed`. Send the payload again to get a proposal.)
**Manual verification required after this scenario** — DLQ records need human review per design.

**LLM called:** Yes — Groq proposes conflict resolution
**Embedding called:** Yes

### Step 1 — Send payload

```bash
curl -s -X POST http://localhost:8000/ingest/sync \
  -H "Content-Type: application/json" \
  -d '{
    "table": "orders",
    "payload": {
      "order_id": 1005,
      "amount": "pending",
      "customer_id": 46
    }
  }' | python3 -m json.tool
```

**Expected HTTP response:**
```json
{"terminal_status": "DLQ", "terminal_reason": "TYPE_CONFLICT: amount is numeric, got TEXT. The proposed change is waiting for review; nothing was executed."}
```

### Step 2 — DB Verification

```bash
# V1 — Payload is in DLQ
docker compose exec db psql -U postgres -d etl_db \
  -c "SELECT target_table, failure_reason, retry_count, resolved,
             raw_payload->>'order_id' AS order_id
      FROM dlq_ingestion_failures
      ORDER BY failed_at DESC
      LIMIT 1;"
```

```bash
# V2 — Row 1005 was NOT inserted into orders
docker compose exec db psql -U postgres -d etl_db \
  -c "SELECT COUNT(*) FROM orders WHERE order_id = 1005;"
```

```bash
# V3 — schema_migration_log has PENDING_REVIEW entry
docker compose exec db psql -U postgres -d etl_db \
  -c "SELECT ddl_statement, status, reviewed_by
      FROM schema_migration_log
      WHERE status = 'PENDING_REVIEW'
      ORDER BY applied_at DESC
      LIMIT 1;"
```

```bash
# V4 — DLQ_RECORD in vector_drift_memory
docker compose exec db psql -U postgres -d etl_db \
  -c "SELECT record_type, content FROM vector_drift_memory
      WHERE record_type = 'DLQ_RECORD'
      ORDER BY created_at DESC
      LIMIT 1;"
```

### Step 3 — Assert

| # | Assertion | How to verify | Pass condition |
|---|---|---|---|
| 5.1 | HTTP response is DLQ | Step 1 output | `terminal_status = DLQ`, `terminal_reason` starts with `TYPE_CONFLICT` |
| 5.2 | DLQ record exists with correct `failure_reason` | V1 output | `failure_reason = TYPE_CONFLICT`, `target_table = orders` |
| 5.3 | `order_id = 1005` not in `orders` table | V2 output | `count = 0` — payload was not inserted |
| 5.4 | `resolved` is false on DLQ record | V1 output | `resolved = f` — awaiting manual review |
| 5.5 | `schema_migration_log` has `PENDING_REVIEW` entry | V3 output | At least one row with `status = PENDING_REVIEW` |
| 5.6 | `DLQ_RECORD` written to `vector_drift_memory` | V4 output | Row present with `record_type = DLQ_RECORD` |

**This scenario requires manual verification by developer after the test run.**
Note in report: "Scenario 5 — DLQ record present. Manual review of `dlq_ingestion_failures` required before `amount` conflict can be resolved."

**If any assertion fails:** Record failure. Write report. Stop. Paste to developer session.

---

## Scenario 6 — Cross-Table Bootstrap and FK Hint

**What this tests:** First payload for a new table `customers`. System bootstraps it from scratch. `id` → `BIGINT` (Layer 1 `id_*` / `*_id` pattern). `email` → `TEXT` (Layer 1 `*_email`). `created_at` → `TIMESTAMPTZ` (Layer 1 `*_at`). SemanticAgent detects that `customers.id` (BIGINT) and `orders.customer_id` (BIGINT) form an inferred FK. Cross-table hint written to `vector_semantic_graph` if confidence > 0.7.

**LLM called:** No (all scalar, rule-based)
**Embedding called:** Yes — including `vector_semantic_graph` write

### Step 1 — Send payload

```bash
curl -s -X POST http://localhost:8000/ingest/sync \
  -H "Content-Type: application/json" \
  -d '{
    "table": "customers",
    "payload": {
      "customer_name": "Ravi Sharma",
      "email": "ravi@example.com",
      "created_at": "2026-09-19T09:00:00Z"
    }
  }' | python3 -m json.tool
```

**Expected HTTP response:**
```json
{
  "terminal_status": "SUCCESS",
  "terminal_reason": null
}
```

### Step 2 — DB Verification

```bash
# V1 — customers table created with correct column types
docker compose exec db psql -U postgres -d etl_db -c "\d customers"
```

```bash
# V2 — Row inserted
docker compose exec db psql -U postgres -d etl_db \
  -c "SELECT * FROM customers;"
```

```bash
# V3 — schema_migration_log entries for customers table
docker compose exec db psql -U postgres -d etl_db \
  -c "SELECT ddl_statement, llm_generated, semantic_note
      FROM schema_migration_log
      WHERE table_name = 'customers'
      ORDER BY applied_at;"
```

```bash
# V4 — Cross-table FK hint in vector_semantic_graph
docker compose exec db psql -U postgres -d etl_db \
  -c "SELECT source_table, source_column, related_table, related_column,
             relationship_type, confidence
      FROM vector_semantic_graph
      ORDER BY created_at DESC;"
```

### Step 3 — Assert

| # | Assertion | How to verify | Pass condition |
|---|---|---|---|
| 6.1 | HTTP response is SUCCESS | Step 1 output | `terminal_status == "SUCCESS"` |
| 6.2 | `customers` table exists | V1 output | Table definition printed |
| 6.3 | `id` column type is `BIGINT` | V1 output | `id bigint` in column list |
| 6.4 | `email` column type is `TEXT` | V1 output | `email text` in column list |
| 6.5 | `created_at` column type is `TIMESTAMPTZ` | V1 output | `created_at timestamp with time zone` |
| 6.6 | Row inserted with correct values | V2 output | `customer_name = Ravi Sharma`, `email = ravi@example.com` |
| 6.7 | All DDL entries for `customers` have `llm_generated = false` | V3 output | All rows `llm_generated = f` |
| 6.8 | FK hint in `vector_semantic_graph` | V4 output | At least one row linking `customers` and `orders` with `relationship_type = INFERRED_FK` and `confidence > 0.7` |

**Note on assertion 6.8:** If `vector_semantic_graph` is empty but all other assertions pass — record as a soft warning, not a hard failure. The FK hint requires SemanticAgent to detect the pattern across both tables. Report the actual `confidence` value found. If confidence ≤ 0.7 the hint exists but was not written — record the actual confidence value in the report.

**If assertions 6.1–6.7 all pass but 6.8 fails:** Mark scenario as PASS WITH WARNING. Continue to Scenario 7. Flag for developer review.

**If any of 6.1–6.7 fail:** Record failure. Write report. Stop. Paste to developer session.

---

## Scenario 7 — Full Audit Trail Verification

**What this tests:** No new payload sent. Queries the full state of all system tables accumulated across Scenarios 1–6. Verifies completeness of the audit trail, pgvector memory, and DLQ state.

**LLM called:** No
**Embedding called:** No

### Step 1 — Full schema_migration_log

```bash
docker compose exec db psql -U postgres -d etl_db \
  -c "SELECT applied_at, table_name, drift_type, llm_generated, status
      FROM schema_migration_log
      ORDER BY applied_at;"
```

### Step 2 — Full vector_drift_memory

```bash
docker compose exec db psql -U postgres -d etl_db \
  -c "SELECT record_type, content, created_at
      FROM vector_drift_memory
      ORDER BY created_at;"
```

### Step 3 — DLQ state

```bash
docker compose exec db psql -U postgres -d etl_db \
  -c "SELECT id, failed_at, target_table, failure_reason, retry_count, resolved
      FROM dlq_ingestion_failures
      ORDER BY failed_at;"
```

### Step 4 — vector_semantic_graph state

```bash
docker compose exec db psql -U postgres -d etl_db \
  -c "SELECT source_table, source_column, related_table, related_column,
             relationship_type, confidence
      FROM vector_semantic_graph
      ORDER BY created_at;"
```

### Step 5 — Column presence log

```bash
docker compose exec db psql -U postgres -d etl_db \
  -c "SELECT table_name, column_name, last_seen_at, status
      FROM column_presence_log
      ORDER BY table_name, column_name;"
```

### Step 6 — Assert

| # | Assertion | How to verify | Pass condition |
|---|---|---|---|
| 7.1 | `schema_migration_log` has at least 9 entries | Step 1 output | ≥ 9 rows (3 from S1 + 2 from S3 + 1 from S4 + 1 PENDING_REVIEW from S5 + 4 from S6) |
| 7.2 | `vector_drift_memory` has entries across all record types | Step 2 output | At least one each of `DRIFT_EVENT`, `SCHEMA_SNAPSHOT`, `VALIDATED_DDL`, `DLQ_RECORD` |
| 7.3 | DLQ has exactly 1 unresolved record | Step 3 output | 1 row, `resolved = f`, `target_table = orders` |
| 7.4 | `column_presence_log` has entries for all tracked columns | Step 5 output | Entries for both `orders` and `customers` tables |

**Scenario 7 is always the final step — no stop-on-failure here.**
Record all output in the report regardless of assertion outcome.

---

## Report Format

After all scenarios complete (or after a stop-on-failure), write the report to `reports/latest_scenario_report.md` using this exact structure:

```markdown
# Scenario Test Report
**Date:** YYYY-MM-DD HH:MM
**Stack state at run start:** db [healthy/unhealthy] | app [healthy/unhealthy]
**Gemini embedding pre-flight:** PASS | FAIL (with model and vector length)
**Total scenarios run:** X / 7
**Overall result:** ALL PASS | STOPPED AT SCENARIO N

---

## Scenario Results

| Scenario | Status | Assertions | Notes |
|---|---|---|---|
| 1 — Initial Bootstrap | PASS / FAIL | X/10 pass | [detail if fail] |
| 2 — No Drift INSERT | PASS / FAIL | X/4 pass | |
| 3 — Scalar + Layer 1 | PASS / FAIL | X/8 pass | |
| 4 — Nested JSONB LLM | PASS / FAIL | X/7 pass | |
| 5 — Type Conflict DLQ | PASS / WARN / FAIL | X/6 pass | Manual review required |
| 6 — Cross-Table FK | PASS / WARN / FAIL | X/8 pass | FK confidence: [value] |
| 7 — Audit Trail | PASS / FAIL | X/4 pass | |

---

## Failure Detail
[If any scenario failed — paste exact assertion number, expected value, actual value, and relevant raw DB output here]

---

## DB State Summary
- `orders` row count: [N]
- `customers` row count: [N]
- `schema_migration_log` total entries: [N]
- `vector_drift_memory` total entries: [N]
- `dlq_ingestion_failures` unresolved: [N]
- `vector_semantic_graph` entries: [N]

---

## Manual Actions Required
- [ ] Scenario 5: Review `dlq_ingestion_failures` record for `orders.amount` type conflict
- [ ] Scenario 6 (if warning): Review FK hint confidence — actual value: [N]
- [ ] [Any other flags]
```

---

## Handoff Entry Template

After writing the report, prepare this HANDOFF entry and show it to the developer for approval before writing to `HANDOFF.md`:

```markdown
## Handoff Entry 13
**Date:** YYYY-MM-DD
**Agent Platform:** [Platform]
**Account Used:** [Account]
**Task Completed:** Live Scenario Testing — All 7 Scenarios
**Status:** COMPLETE | STOPPED AT SCENARIO N

---

### Files Created
- `reports/latest_scenario_report.md` — full scenario test report

### Files Modified
- None

### Current Module State
[Paste the Scenario Results table from the report]

### Decisions Made (Deviations from AGENT.md)
None — scenario test execution only.

### Tests Written
None — scenarios executed against live stack, not pytest.

### Tests NOT Yet Written
None — all pytest layers already complete (307/307).

### Open GraphState Fields
None.

### Blockers / Unresolved Questions
[List any FAIL or WARN scenarios with the exact assertion that failed]
[Scenario 5 DLQ manual review always goes here]

### Next Task
**Docker hardening and production readiness — or bug fix as instructed by developer**
[If all scenarios passed]: System is fully validated end-to-end. Awaiting developer
instruction on next development phase.
[If stopped on failure]: Awaiting developer bug fix instruction before resuming
scenario N+1 through 7.
```

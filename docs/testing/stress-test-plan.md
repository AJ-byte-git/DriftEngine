# STRESS_TEST_PLAN.md — SaaS Real-Life Stress Test
## Autonomous Schema Drift & ETL Migration Engine

> Agent-executable end-to-end stress test. One agent runs all 4 phases sequentially.
> Read AGENT.md, HANDOFF.md, and SCENARIO_TESTS.md before starting.
> Docker stack must be running. Seed data must be injected before Phase A begins.
> Stop on hard failures. Log all warnings. Do not clean up data after the run.

---

## Table of Contents

- [Pre-Run Setup](#pre-run-setup)
- [API Limit Awareness](#api-limit-awareness)
- [Performance Metric Collection](#performance-metric-collection)
- [Phase A — Baseline Ingestion](#phase-a--baseline-ingestion-payloads-115)
- [Phase B — Controlled Drift Injection](#phase-b--controlled-drift-injection-payloads-1633)
- [Phase C — Adversarial & Concurrent Stress](#phase-c--adversarial--concurrent-stress-payloads-3446)
- [Phase D — Stale Detection & Semantic Graph Verification](#phase-d--stale-detection--semantic-graph-verification-payloads-4750)
- [Report Structure](#report-structure)
- [Handoff Entry Template](#handoff-entry-template)

---

## Pre-Run Setup

Complete every step before sending Payload 1. Do not skip.

### Step 1 — Verify Docker stack is healthy

```bash
docker compose ps
curl -s http://localhost:8000/health
```

**Pass condition:** Both `db` and `app` running. Health endpoint returns non-error JSON.
App container may show Docker healthcheck `unhealthy` due to missing `curl` in slim image — this is a known issue and does not affect functionality. Confirm by checking the health endpoint directly.

### Step 2 — Set stale column threshold to 20

```bash
# Edit .env — change STALE_COLUMN_THRESHOLD from 100 to 20
# Then restart the app container
docker compose restart app worker
sleep 5
curl -s http://localhost:8000/health
```

Confirm the app came back up cleanly after restart.

### Step 3 — Inject seed data

```bash
docker compose exec -T db psql -U postgres -d etl_db < seed_data.sql
```

Verify:

```bash
docker compose exec -T db psql -U postgres -d etl_db \
  -c "SELECT COUNT(*) FROM tenants;"
# Expected: 5

docker compose exec -T db psql -U postgres -d etl_db \
  -c "SELECT COUNT(*) FROM users;"
# Expected: 25
```

If either count is wrong — stop. Do not proceed. Report to developer session.

### Step 4 — Verify system tables are clean

```bash
docker compose exec -T db psql -U postgres -d etl_db \
  -c "SELECT COUNT(*) FROM schema_migration_log;"
# Expected: 0

docker compose exec -T db psql -U postgres -d etl_db \
  -c "SELECT COUNT(*) FROM vector_drift_memory;"
# Expected: 0

docker compose exec -T db psql -U postgres -d etl_db \
  -c "SELECT COUNT(*) FROM dlq_ingestion_failures;"
# Expected: 0
```

If any count is non-zero — previous test run data exists. Report to developer for cleanup decision before proceeding.

### Step 5 — Start Docker log capture

Start capturing Docker logs to files before the first payload. Run these in the background:

```bash
docker compose logs -f app worker > logs/stress_app.log 2>&1 &
docker compose logs -f db > logs/stress_db.log 2>&1 &
```

Create the `logs/` directory first if it doesn't exist:

```bash
mkdir -p logs
```

Record both background process PIDs — you will need them to stop log capture at the end.

### Step 6 — Verify Gemini embedding is reachable

```bash
docker compose exec app python -c "
import asyncio
from app.semantic.embeddings import embed
async def check():
    vector, model = await embed('stress test pre-flight')
    print(f'Model: {model}, Length: {len(vector)}')
asyncio.run(check())
"
```

**Pass condition:** `Model: gemini, Length: 768`
If not gemini — stop. Report to developer. Do not proceed.

---

## API Limit Awareness

Free tier constraints for this run:

| Provider | Limit | Estimated usage this run |
|---|---|---|
| Groq | ~1,000 requests/day | ~8 calls (payloads 28–33 + concurrent conflicts) |
| Gemini LLM (`gemini-3.5-flash`) | ~1,500 requests/day | ~8 calls (same as Groq — fallback only) |
| Gemini Embedding (`gemini-embedding-001`) | ~1,500 requests/day | ~150–200 calls (2–4 per payload × 50 payloads) |

**Gemini embedding is the binding constraint.** If a `429 RESOURCE_EXHAUSTED` error appears during the run:
1. Wait 60 seconds
2. Retry the payload once
3. If still 429 — stop the run, record which payload failed, report to developer
4. Do not attempt to continue past a sustained 429 — embedding failures mean MemoryAgent cannot write and RAG quality degrades for all subsequent payloads

Between phases — add a 10-second pause to avoid burst rate limiting:
```bash
sleep 10
```

---

## Performance Metric Collection

For every payload, record the following before moving to the next:

```
Payload N | Table | Latency: Xms | Status: SUCCESS/DLQ/PENDING_REVIEW | Drift: NO_DRIFT/NEW_SCALAR/TYPE_WIDENING/NEW_NESTED/TYPE_CONFLICT | LLM: Y/N | Embed: Y/N
```

Measure latency as wall clock time from curl send to response received:

```bash
time curl -s -X POST http://localhost:8000/ingest/sync \
  -H "Content-Type: application/json" \
  -d '{...}' | python3 -m json.tool
```

Use the `real` value from `time` output as latency.

Aggregate metrics to compute at end of run:
- Average latency — NO_DRIFT path
- Average latency — scalar drift path (rule-based DDL, no LLM)
- Average latency — LLM path (NEW_NESTED or TYPE_CONFLICT)
- Peak latency across all 50 payloads
- Total wall clock time for concurrent phase (Phase C2)
- Total Groq calls made
- Total Gemini embedding calls made

---

## Phase A — Baseline Ingestion (Payloads 1–15)

**Goal:** Establish baseline performance. Verify pre-existing table handling. Build initial RAG memory.
**LLM calls expected:** 0
**Embedding calls expected:** ~45 (3 per payload average)

---

### Payload 1 — tenants, Stackline Analytics (NO_DRIFT)

```bash
curl -s -X POST http://localhost:8000/ingest/sync \
  -H "Content-Type: application/json" \
  -d '{
    "table": "tenants",
    "payload": {
      "id": 1,
      "company_name": "Stackline Analytics",
      "domain": "stacklineanalytics.example",
      "billing_email": "billing@stacklineanalytics.example",
      "plan_tier": "enterprise",
      "account_status": "active",
      "website_url": "https://stacklineanalytics.example",
      "employee_count": 840,
      "country_code": "US",
      "created_at": "2023-03-14T09:22:00Z",
      "updated_at": "2025-11-05T14:10:33Z"
    }
  }' | python3 -m json.tool
```

**Expected:** `SUCCESS`. No `schema_migration_log` entry. `column_presence_log` updated — `internal_notes` and `legacy_crm_id` absence count starts at 1.

---

### Payload 2 — tenants, Loopkit (NO_DRIFT)

```bash
curl -s -X POST http://localhost:8000/ingest/sync \
  -H "Content-Type: application/json" \
  -d '{
    "table": "tenants",
    "payload": {
      "id": 2,
      "company_name": "Loopkit",
      "domain": "loopkit.example",
      "billing_email": "finance@loopkit.example",
      "plan_tier": "growth",
      "account_status": "active",
      "website_url": "https://loopkit.example",
      "employee_count": 47,
      "country_code": "CA",
      "created_at": "2024-01-08T17:45:00Z",
      "updated_at": "2026-01-19T08:55:12Z"
    }
  }' | python3 -m json.tool
```

**Expected:** `SUCCESS`. No DDL.

---

### Payload 3 — tenants, Ferrovane Systems (NO_DRIFT)

```bash
curl -s -X POST http://localhost:8000/ingest/sync \
  -H "Content-Type: application/json" \
  -d '{
    "table": "tenants",
    "payload": {
      "id": 3,
      "company_name": "Ferrovane Systems GmbH",
      "domain": "ferrovane-systems.example",
      "billing_email": "accounts@ferrovane-systems.example",
      "plan_tier": "starter",
      "account_status": "trialing",
      "website_url": "https://ferrovane-systems.example",
      "employee_count": 12,
      "country_code": "DE",
      "created_at": "2025-09-01T11:00:00Z",
      "updated_at": "2025-09-01T11:00:00Z"
    }
  }' | python3 -m json.tool
```

**Expected:** `SUCCESS`. No DDL.

---

### Payload 4 — tenants, Meridian Health Tech (NO_DRIFT)

```bash
curl -s -X POST http://localhost:8000/ingest/sync \
  -H "Content-Type: application/json" \
  -d '{
    "table": "tenants",
    "payload": {
      "id": 4,
      "company_name": "Meridian Health Tech",
      "domain": "meridianhealth.example",
      "billing_email": "billing@meridianhealth.example",
      "plan_tier": "enterprise",
      "account_status": "suspended",
      "website_url": "https://meridianhealth.example/platform",
      "employee_count": 2300,
      "country_code": "US",
      "created_at": "2022-07-20T13:30:00Z",
      "updated_at": "2026-02-28T16:40:00Z"
    }
  }' | python3 -m json.tool
```

**Expected:** `SUCCESS`. No DDL.

---

### Payload 5 — tenants, Nuvostra (NO_DRIFT)

```bash
curl -s -X POST http://localhost:8000/ingest/sync \
  -H "Content-Type: application/json" \
  -d '{
    "table": "tenants",
    "payload": {
      "id": 5,
      "company_name": "Nuvostra",
      "domain": "nuvostra.example",
      "billing_email": "ops-billing@nuvostra.example",
      "plan_tier": "growth",
      "account_status": "active",
      "website_url": "https://nuvostra.example",
      "employee_count": 195,
      "country_code": "GB",
      "created_at": "2023-11-30T08:00:00Z",
      "updated_at": "2026-03-10T10:22:45Z"
    }
  }' | python3 -m json.tool
```

**Expected:** `SUCCESS`. No DDL. After payload 5: `internal_notes` and `legacy_crm_id` absence count = 5 in `column_presence_log`.

---

### Payloads 6–10 — users, one per tenant (NO_DRIFT)

Send one owner-role user per tenant. Use user IDs: 1 (Priya Sundaram, tenant 1), 8 (Marcus Osei, tenant 2), 13 (Elke Hartmann, tenant 3), 17 (Sandra Obi, tenant 4), 21 (Charlotte Finch, tenant 5).

**Payload 6 — Priya Sundaram:**
```bash
curl -s -X POST http://localhost:8000/ingest/sync \
  -H "Content-Type: application/json" \
  -d '{
    "table": "users",
    "payload": {
      "id": 1,
      "tenant_id": 1,
      "full_name": "Priya Sundaram",
      "email": "p.sundaram@stacklineanalytics.example",
      "role": "owner",
      "account_status": "active",
      "email_verified": true,
      "login_count": 1420,
      "last_login_at": "2026-03-21T08:44:00Z",
      "created_at": "2023-03-14T09:30:00Z",
      "updated_at": "2026-03-21T08:44:00Z"
    }
  }' | python3 -m json.tool
```

**Payload 7 — Marcus Osei:**
```bash
curl -s -X POST http://localhost:8000/ingest/sync \
  -H "Content-Type: application/json" \
  -d '{
    "table": "users",
    "payload": {
      "id": 8,
      "tenant_id": 2,
      "full_name": "Marcus Osei",
      "email": "marcus@loopkit.example",
      "role": "owner",
      "account_status": "active",
      "email_verified": true,
      "login_count": 764,
      "last_login_at": "2026-03-21T07:55:00Z",
      "created_at": "2024-01-08T18:00:00Z",
      "updated_at": "2026-03-21T07:55:00Z"
    }
  }' | python3 -m json.tool
```

**Payload 8 — Elke Hartmann:**
```bash
curl -s -X POST http://localhost:8000/ingest/sync \
  -H "Content-Type: application/json" \
  -d '{
    "table": "users",
    "payload": {
      "id": 13,
      "tenant_id": 3,
      "full_name": "Elke Hartmann",
      "email": "e.hartmann@ferrovane-systems.example",
      "role": "owner",
      "account_status": "active",
      "email_verified": true,
      "login_count": 38,
      "last_login_at": "2026-03-20T08:10:00Z",
      "created_at": "2025-09-01T11:15:00Z",
      "updated_at": "2026-03-20T08:10:00Z"
    }
  }' | python3 -m json.tool
```

**Payload 9 — Sandra Obi:**
```bash
curl -s -X POST http://localhost:8000/ingest/sync \
  -H "Content-Type: application/json" \
  -d '{
    "table": "users",
    "payload": {
      "id": 17,
      "tenant_id": 4,
      "full_name": "Sandra Obi",
      "email": "s.obi@meridianhealth.example",
      "role": "owner",
      "account_status": "suspended",
      "email_verified": true,
      "login_count": 3102,
      "last_login_at": "2025-12-01T16:30:00Z",
      "created_at": "2022-07-20T14:00:00Z",
      "updated_at": "2025-12-01T16:30:00Z"
    }
  }' | python3 -m json.tool
```

**Payload 10 — Charlotte Finch:**
```bash
curl -s -X POST http://localhost:8000/ingest/sync \
  -H "Content-Type: application/json" \
  -d '{
    "table": "users",
    "payload": {
      "id": 21,
      "tenant_id": 5,
      "full_name": "Charlotte Finch",
      "email": "c.finch@nuvostra.example",
      "role": "owner",
      "account_status": "active",
      "email_verified": true,
      "login_count": 892,
      "last_login_at": "2026-03-21T09:01:00Z",
      "created_at": "2023-11-30T08:30:00Z",
      "updated_at": "2026-03-21T09:01:00Z"
    }
  }' | python3 -m json.tool
```

**Expected for all 6–10:** `SUCCESS`. No DDL. `timezone_deprecated` and `temp_password_flag` absence count = 5 after payload 10.

---

### Payload 11 — subscriptions, bootstrap (Stackline)

```bash
curl -s -X POST http://localhost:8000/ingest/sync \
  -H "Content-Type: application/json" \
  -d '{
    "table": "subscriptions",
    "payload": {
      "id": 1,
      "tenant_id": 1,
      "plan_name": "Enterprise Plus",
      "status": "active",
      "billing_cycle": "annual",
      "plan_amount": 24000.00,
      "started_at": "2023-03-14T00:00:00Z",
      "renews_at": "2026-03-14T00:00:00Z"
    }
  }' | python3 -m json.tool
```

**Expected:** `SUCCESS`. Table `subscriptions` bootstrapped. `tenant_id` → `BIGINT` (Layer 1), `plan_amount` → `NUMERIC(18,4)` (Layer 1), `started_at` → `TIMESTAMPTZ` (Layer 1), `renews_at` → `TIMESTAMPTZ` (Layer 1). 4+ entries in `schema_migration_log`.

---

### Payload 12 — subscriptions, Loopkit

```bash
curl -s -X POST http://localhost:8000/ingest/sync \
  -H "Content-Type: application/json" \
  -d '{
    "table": "subscriptions",
    "payload": {
      "id": 2,
      "tenant_id": 2,
      "plan_name": "Growth Monthly",
      "status": "active",
      "billing_cycle": "monthly",
      "plan_amount": 299.00,
      "started_at": "2024-01-08T00:00:00Z",
      "renews_at": "2026-04-08T00:00:00Z"
    }
  }' | python3 -m json.tool
```

**Expected:** `SUCCESS`. No new DDL — schema already matches.

---

### Payload 13 — subscriptions, Nuvostra

```bash
curl -s -X POST http://localhost:8000/ingest/sync \
  -H "Content-Type: application/json" \
  -d '{
    "table": "subscriptions",
    "payload": {
      "id": 3,
      "tenant_id": 5,
      "plan_name": "Growth Annual",
      "status": "active",
      "billing_cycle": "annual",
      "plan_amount": 2988.00,
      "started_at": "2023-11-30T00:00:00Z",
      "renews_at": "2026-11-30T00:00:00Z"
    }
  }' | python3 -m json.tool
```

**Expected:** `SUCCESS`. No new DDL.

---

### Payload 14 — events, bootstrap

```bash
curl -s -X POST http://localhost:8000/ingest/sync \
  -H "Content-Type: application/json" \
  -d '{
    "table": "events",
    "payload": {
      "id": 1,
      "user_id": 1,
      "tenant_id": 1,
      "event_type": "user.login",
      "occurred_at": "2026-03-21T08:44:00Z"
    }
  }' | python3 -m json.tool
```

**Expected:** `SUCCESS`. Table `events` bootstrapped. `user_id` → `BIGINT` (Layer 1), `tenant_id` → `BIGINT` (Layer 1), `occurred_at` → `TIMESTAMPTZ` (Layer 1).

---

### Payload 15 — invoices, bootstrap

```bash
curl -s -X POST http://localhost:8000/ingest/sync \
  -H "Content-Type: application/json" \
  -d '{
    "table": "invoices",
    "payload": {
      "id": 1,
      "subscription_id": 1,
      "tenant_id": 1,
      "amount_due": 24000.00,
      "status": "paid",
      "issued_at": "2025-03-14T00:00:00Z",
      "due_at": "2025-03-28T00:00:00Z"
    }
  }' | python3 -m json.tool
```

**Expected:** `SUCCESS`. Table `invoices` bootstrapped. `subscription_id` → `BIGINT` (Layer 1), `tenant_id` → `BIGINT` (Layer 1), `amount_due` → `NUMERIC(18,4)` (Layer 1), `issued_at` → `TIMESTAMPTZ` (Layer 1), `due_at` → `TIMESTAMPTZ` (Layer 1).

---

### Phase A Assertions

```bash
# A1 — All 5 tables exist
docker compose exec -T db psql -U postgres -d etl_db \
  -c "SELECT tablename FROM pg_tables WHERE schemaname = 'public' ORDER BY tablename;"
# Expected: customers (if seeded), events, invoices, subscriptions, tenants, users

# A2 — schema_migration_log has entries only for bootstrapped tables
docker compose exec -T db psql -U postgres -d etl_db \
  -c "SELECT DISTINCT table_name FROM schema_migration_log ORDER BY table_name;"
# Expected: events, invoices, subscriptions — NOT tenants or users

# A3 — RAG memory established
docker compose exec -T db psql -U postgres -d etl_db \
  -c "SELECT record_type, COUNT(*) FROM vector_drift_memory GROUP BY record_type;"
# Expected: DRIFT_EVENT, SCHEMA_SNAPSHOT, VALIDATED_DDL all present

# A4 — Stale column absence counts incrementing
docker compose exec -T db psql -U postgres -d etl_db \
  -c "SELECT table_name, column_name, status FROM column_presence_log
      WHERE column_name IN ('internal_notes','legacy_crm_id','timezone_deprecated','temp_password_flag')
      ORDER BY table_name, column_name;"
# Expected: all 4 present, none yet flagged STALE_COLUMN_CANDIDATE

# A5 — Baseline performance
# Record average latency for payloads 1-10 (NO_DRIFT path) and 11-15 (bootstrap path)
```

**Pause 10 seconds before Phase B:**
```bash
sleep 10
```

---

## Phase B — Controlled Drift Injection (Payloads 16–33)

**Goal:** Exercise every drift type. LLM calls begin. RAG context should be non-empty.
**LLM calls expected:** 6 (payloads 28–33)
**Embedding calls expected:** ~54

---

### Sub-phase B1 — Type Widening on Pre-Existing Tables (Payloads 16–19)

### Payload 16 — tenants, website_url widening (TYPE_WIDENING)

```bash
curl -s -X POST http://localhost:8000/ingest/sync \
  -H "Content-Type: application/json" \
  -d '{
    "table": "tenants",
    "payload": {
      "id": 1,
      "company_name": "Stackline Analytics",
      "domain": "stacklineanalytics.example",
      "billing_email": "billing@stacklineanalytics.example",
      "plan_tier": "enterprise",
      "account_status": "active",
      "website_url": "https://stacklineanalytics.example/platform/analytics/dashboard/overview/reports/custom",
      "employee_count": 840,
      "country_code": "US",
      "created_at": "2023-03-14T09:22:00Z",
      "updated_at": "2026-03-22T10:00:00Z"
    }
  }' | python3 -m json.tool
```

**Expected:** `SUCCESS`. `TYPE_WIDENING` on `website_url VARCHAR(100)` → `TEXT`. Rule-based. No LLM.

**Verify:**
```bash
docker compose exec -T db psql -U postgres -d etl_db \
  -c "SELECT column_name, data_type, character_maximum_length
      FROM information_schema.columns
      WHERE table_name = 'tenants' AND column_name = 'website_url';"
# Expected: data_type = text, character_maximum_length = null
```

---

### Payload 17 — tenants, employee_count widening (TYPE_WIDENING)

```bash
curl -s -X POST http://localhost:8000/ingest/sync \
  -H "Content-Type: application/json" \
  -d '{
    "table": "tenants",
    "payload": {
      "id": 4,
      "company_name": "Meridian Health Tech",
      "domain": "meridianhealth.example",
      "billing_email": "billing@meridianhealth.example",
      "plan_tier": "enterprise",
      "account_status": "suspended",
      "website_url": "https://meridianhealth.example/platform",
      "employee_count": 5000000000,
      "country_code": "US",
      "created_at": "2022-07-20T13:30:00Z",
      "updated_at": "2026-03-22T10:00:00Z"
    }
  }' | python3 -m json.tool
```

**Expected:** `SUCCESS`. `TYPE_WIDENING` on `employee_count INTEGER` → `BIGINT`. Rule-based. No LLM.

---

### Payload 18 — users, email widening (TYPE_WIDENING)

```bash
curl -s -X POST http://localhost:8000/ingest/sync \
  -H "Content-Type: application/json" \
  -d '{
    "table": "users",
    "payload": {
      "id": 99,
      "tenant_id": 1,
      "full_name": "Alexander Bartholomew-Cunningham",
      "email": "alexander.bartholomew-cunningham+saas-notifications@enterprise.stacklineanalytics.example",
      "role": "member",
      "account_status": "active",
      "email_verified": true,
      "login_count": 3,
      "created_at": "2026-03-22T09:00:00Z",
      "updated_at": "2026-03-22T09:00:00Z"
    }
  }' | python3 -m json.tool
```

**Expected:** `SUCCESS`. `TYPE_WIDENING` on `email VARCHAR(120)` → `TEXT`. Rule-based. No LLM. Email value is 87 characters — longer than 120 would be flagged, but the widening is triggered by type inference detecting the column is too narrow for the incoming TEXT value.

**Note:** If the system does not widen VARCHAR(120) because the value fits — record this as a soft finding. The widening should be triggered by type incompatibility detection, not value length at INSERT time.

---

### Payload 19 — users, login_count widening (TYPE_WIDENING)

```bash
curl -s -X POST http://localhost:8000/ingest/sync \
  -H "Content-Type: application/json" \
  -d '{
    "table": "users",
    "payload": {
      "id": 1,
      "tenant_id": 1,
      "full_name": "Priya Sundaram",
      "email": "p.sundaram@stacklineanalytics.example",
      "role": "owner",
      "account_status": "active",
      "email_verified": true,
      "login_count": 9999999999,
      "last_login_at": "2026-03-22T08:44:00Z",
      "created_at": "2023-03-14T09:30:00Z",
      "updated_at": "2026-03-22T08:44:00Z"
    }
  }' | python3 -m json.tool
```

**Expected:** `SUCCESS`. `TYPE_WIDENING` on `login_count INTEGER` → `BIGINT`. Rule-based. No LLM.

---

### Sub-phase B1 Assertions

```bash
docker compose exec -T db psql -U postgres -d etl_db \
  -c "SELECT column_name, data_type FROM information_schema.columns
      WHERE table_name = 'tenants' AND column_name IN ('website_url','employee_count')
      ORDER BY column_name;"
# Expected: employee_count = bigint, website_url = text

docker compose exec -T db psql -U postgres -d etl_db \
  -c "SELECT column_name, data_type FROM information_schema.columns
      WHERE table_name = 'users' AND column_name IN ('email','login_count')
      ORDER BY column_name;"
# Expected: email = text, login_count = bigint

docker compose exec -T db psql -U postgres -d etl_db \
  -c "SELECT drift_type, llm_generated FROM schema_migration_log
      WHERE drift_type = 'TYPE_WIDENING';"
# Expected: 4 rows, all llm_generated = f
```

---

### Sub-phase B2 — New Scalar Fields on Pre-Existing Tables (Payloads 20–24)

### Payload 20 — tenants, stripe_customer_id (NEW_SCALAR)

```bash
curl -s -X POST http://localhost:8000/ingest/sync \
  -H "Content-Type: application/json" \
  -d '{
    "table": "tenants",
    "payload": {
      "id": 1,
      "company_name": "Stackline Analytics",
      "domain": "stacklineanalytics.example",
      "billing_email": "billing@stacklineanalytics.example",
      "plan_tier": "enterprise",
      "account_status": "active",
      "stripe_customer_id": "cus_Pq7mX2abcDEF",
      "created_at": "2023-03-14T09:22:00Z",
      "updated_at": "2026-03-22T10:05:00Z"
    }
  }' | python3 -m json.tool
```

**Expected:** `SUCCESS`. `NEW_SCALAR`. `stripe_customer_id` value is a string → `TEXT`. Note: Layer 1 matches `_id` suffix → `BIGINT`, but value `"cus_Pq7mX2abcDEF"` is a string. Raw inference wins — `TEXT`. Record which type was applied in the report.

---

### Payload 21 — tenants, trial_ends_at (NEW_SCALAR, Layer 1)

```bash
curl -s -X POST http://localhost:8000/ingest/sync \
  -H "Content-Type: application/json" \
  -d '{
    "table": "tenants",
    "payload": {
      "id": 3,
      "company_name": "Ferrovane Systems GmbH",
      "domain": "ferrovane-systems.example",
      "billing_email": "accounts@ferrovane-systems.example",
      "plan_tier": "starter",
      "account_status": "trialing",
      "trial_ends_at": "2026-04-01T23:59:59Z",
      "created_at": "2025-09-01T11:00:00Z",
      "updated_at": "2026-03-22T10:05:00Z"
    }
  }' | python3 -m json.tool
```

**Expected:** `SUCCESS`. `NEW_SCALAR`. Layer 1 `_at` → `TIMESTAMPTZ`. Rule-based. `semantic_note` null (scalar path).

---

### Payload 22 — users, avatar_url (NEW_SCALAR, Layer 1)

```bash
curl -s -X POST http://localhost:8000/ingest/sync \
  -H "Content-Type: application/json" \
  -d '{
    "table": "users",
    "payload": {
      "id": 8,
      "tenant_id": 2,
      "full_name": "Marcus Osei",
      "email": "marcus@loopkit.example",
      "role": "owner",
      "account_status": "active",
      "email_verified": true,
      "login_count": 765,
      "avatar_url": "https://avatars.loopkit.example/marcus-osei-v2.png",
      "created_at": "2024-01-08T18:00:00Z",
      "updated_at": "2026-03-22T10:10:00Z"
    }
  }' | python3 -m json.tool
```

**Expected:** `SUCCESS`. `NEW_SCALAR`. Layer 1 `_url` → `TEXT`. Rule-based.

---

### Payload 23 — users, last_ip_address (NEW_SCALAR, no Layer 1)

```bash
curl -s -X POST http://localhost:8000/ingest/sync \
  -H "Content-Type: application/json" \
  -d '{
    "table": "users",
    "payload": {
      "id": 21,
      "tenant_id": 5,
      "full_name": "Charlotte Finch",
      "email": "c.finch@nuvostra.example",
      "role": "owner",
      "account_status": "active",
      "email_verified": true,
      "login_count": 893,
      "last_ip_address": "185.220.101.47",
      "created_at": "2023-11-30T08:30:00Z",
      "updated_at": "2026-03-22T09:01:00Z"
    }
  }' | python3 -m json.tool
```

**Expected:** `SUCCESS`. `NEW_SCALAR`. No Layer 1 match → raw inference `TEXT`. Rule-based.

---

### Payload 24 — users, mfa_enabled (NEW_SCALAR, BOOLEAN)

```bash
curl -s -X POST http://localhost:8000/ingest/sync \
  -H "Content-Type: application/json" \
  -d '{
    "table": "users",
    "payload": {
      "id": 13,
      "tenant_id": 3,
      "full_name": "Elke Hartmann",
      "email": "e.hartmann@ferrovane-systems.example",
      "role": "owner",
      "account_status": "active",
      "email_verified": true,
      "login_count": 39,
      "mfa_enabled": true,
      "created_at": "2025-09-01T11:15:00Z",
      "updated_at": "2026-03-22T08:10:00Z"
    }
  }' | python3 -m json.tool
```

**Expected:** `SUCCESS`. `NEW_SCALAR`. Value is boolean → `BOOLEAN`. Rule-based. No Layer 1 prefix match needed.

---

### Sub-phase B3 — New Scalar Fields on Bootstrapped Tables (Payloads 25–27)

### Payload 25 — subscriptions, cancelled_at + cancellation_reason (NEW_SCALAR)

```bash
curl -s -X POST http://localhost:8000/ingest/sync \
  -H "Content-Type: application/json" \
  -d '{
    "table": "subscriptions",
    "payload": {
      "id": 4,
      "tenant_id": 4,
      "plan_name": "Enterprise Plus",
      "status": "cancelled",
      "billing_cycle": "annual",
      "plan_amount": 24000.00,
      "started_at": "2022-07-20T00:00:00Z",
      "renews_at": "2026-07-20T00:00:00Z",
      "cancelled_at": "2026-02-28T00:00:00Z",
      "cancellation_reason": "contract_non_renewal"
    }
  }' | python3 -m json.tool
```

**Expected:** `SUCCESS`. Two `NEW_SCALAR` DDL items. `cancelled_at` → `TIMESTAMPTZ` (Layer 1 `_at`). `cancellation_reason` → `TEXT`. Both rule-based.

---

### Payload 26 — events, session_id + ip_address + platform (NEW_SCALAR)

```bash
curl -s -X POST http://localhost:8000/ingest/sync \
  -H "Content-Type: application/json" \
  -d '{
    "table": "events",
    "payload": {
      "id": 2,
      "user_id": 8,
      "tenant_id": 2,
      "event_type": "feature.used",
      "occurred_at": "2026-03-21T14:30:00Z",
      "session_id": "sess_8f3k2mXpQr",
      "ip_address": "104.28.55.102",
      "platform": "web"
    }
  }' | python3 -m json.tool
```

**Expected:** `SUCCESS`. Three `NEW_SCALAR` DDL items. All `TEXT`. Rule-based.

---

### Payload 27 — invoices, paid_at + payment_method (NEW_SCALAR)

```bash
curl -s -X POST http://localhost:8000/ingest/sync \
  -H "Content-Type: application/json" \
  -d '{
    "table": "invoices",
    "payload": {
      "id": 2,
      "subscription_id": 2,
      "tenant_id": 2,
      "amount_due": 299.00,
      "status": "paid",
      "issued_at": "2026-03-01T00:00:00Z",
      "due_at": "2026-03-15T00:00:00Z",
      "paid_at": "2026-03-08T11:22:00Z",
      "payment_method": "card"
    }
  }' | python3 -m json.tool
```

**Expected:** `SUCCESS`. `paid_at` → `TIMESTAMPTZ` (Layer 1 `_at`). `payment_method` → `TEXT`. Rule-based.

---

### Sub-phase B4 — Nested Objects via LLM (Payloads 28–31)

**Note:** Each of these will trigger a Groq API call. Expect 3–10 seconds latency per payload. If Groq returns 429 — wait 60 seconds and retry once before reporting to developer.

### Payload 28 — tenants, metadata JSONB (NEW_NESTED, LLM)

```bash
curl -s -X POST http://localhost:8000/ingest/sync \
  -H "Content-Type: application/json" \
  -d '{
    "table": "tenants",
    "payload": {
      "id": 2,
      "company_name": "Loopkit",
      "domain": "loopkit.example",
      "billing_email": "finance@loopkit.example",
      "plan_tier": "growth",
      "account_status": "active",
      "metadata": {
        "industry": "developer_tools",
        "employees_range": "25-50",
        "source": "product_led_growth",
        "referral_code": "PH2024"
      },
      "created_at": "2024-01-08T17:45:00Z",
      "updated_at": "2026-03-22T10:15:00Z"
    }
  }' | python3 -m json.tool
```

**Expected:** `SUCCESS`. `NEW_NESTED`. Layer 1 `_meta` → `JSONB`. LLM called with RAG context. `llm_generated: true`. `rag_context_used` non-empty (Phase A built memory). Column `metadata JSONB` added.

**After this payload — record `rag_context_used` from schema_migration_log:**
```bash
docker compose exec -T db psql -U postgres -d etl_db \
  -c "SELECT rag_context_used FROM schema_migration_log
      WHERE ddl_statement LIKE '%metadata%'
      ORDER BY applied_at DESC LIMIT 1;"
```

---

### Payload 29 — events, properties JSONB (NEW_NESTED, LLM)

```bash
curl -s -X POST http://localhost:8000/ingest/sync \
  -H "Content-Type: application/json" \
  -d '{
    "table": "events",
    "payload": {
      "id": 3,
      "user_id": 21,
      "tenant_id": 5,
      "event_type": "report.viewed",
      "occurred_at": "2026-03-21T09:15:00Z",
      "session_id": "sess_9g4l3nYqRs",
      "properties": {
        "page": "/reports/revenue",
        "duration_ms": 4820,
        "referrer": "dashboard",
        "filters": {
          "date_range": "30d",
          "view": "chart",
          "breakdown": "tenant"
        }
      }
    }
  }' | python3 -m json.tool
```

**Expected:** `SUCCESS`. `NEW_NESTED`. Deep nesting (2 levels) → LLM should choose `JSONB`. `llm_generated: true`.

---

### Payload 30 — users, preferences JSONB (NEW_NESTED, LLM)

```bash
curl -s -X POST http://localhost:8000/ingest/sync \
  -H "Content-Type: application/json" \
  -d '{
    "table": "users",
    "payload": {
      "id": 22,
      "tenant_id": 5,
      "full_name": "Idris Kamara",
      "email": "i.kamara@nuvostra.example",
      "role": "admin",
      "account_status": "active",
      "email_verified": true,
      "login_count": 611,
      "preferences": {
        "theme": "dark",
        "notifications": {
          "email": true,
          "sms": false,
          "in_app": true
        },
        "timezone": "Europe/London",
        "language": "en-GB"
      },
      "created_at": "2023-12-05T10:00:00Z",
      "updated_at": "2026-03-22T11:45:00Z"
    }
  }' | python3 -m json.tool
```

**Expected:** `SUCCESS`. `NEW_NESTED`. LLM → `JSONB`. `llm_generated: true`.

---

### Payload 31 — subscriptions, plan_features JSONB (NEW_NESTED, LLM)

```bash
curl -s -X POST http://localhost:8000/ingest/sync \
  -H "Content-Type: application/json" \
  -d '{
    "table": "subscriptions",
    "payload": {
      "id": 1,
      "tenant_id": 1,
      "plan_name": "Enterprise Plus",
      "status": "active",
      "billing_cycle": "annual",
      "plan_amount": 24000.00,
      "started_at": "2023-03-14T00:00:00Z",
      "renews_at": "2026-03-14T00:00:00Z",
      "plan_features": {
        "seats": 500,
        "api_calls_per_day": 1000000,
        "sso_enabled": true,
        "audit_log_retention_days": 365,
        "integrations": ["slack", "github", "jira", "salesforce", "okta"]
      }
    }
  }' | python3 -m json.tool
```

**Expected:** `SUCCESS`. `NEW_NESTED`. Array inside object → LLM should choose `JSONB`. `llm_generated: true`.

---

### Sub-phase B5 — Type Conflicts, Shadow Column Resolution (Payloads 32–33)

### Payload 32 — invoices, amount_due type conflict (TYPE_CONFLICT, LLM)

```bash
curl -s -X POST http://localhost:8000/ingest/sync \
  -H "Content-Type: application/json" \
  -d '{
    "table": "invoices",
    "payload": {
      "id": 3,
      "subscription_id": 3,
      "tenant_id": 5,
      "amount_due": "waived",
      "status": "waived",
      "issued_at": "2026-03-01T00:00:00Z",
      "due_at": "2026-03-15T00:00:00Z"
    }
  }' | python3 -m json.tool
```

**Expected:** `PENDING_REVIEW`. LLM proposes shadow column `amount_due_text TEXT`. Validation passes. `status = PENDING_REVIEW` in `schema_migration_log`. Original payload value `"waived"` NOT inserted into `amount_due` (numeric column unchanged). Payload itself goes to DLQ or is partially handled — record actual behaviour.

---

### Payload 33 — subscriptions, plan_amount type conflict (TYPE_CONFLICT, LLM)

```bash
curl -s -X POST http://localhost:8000/ingest/sync \
  -H "Content-Type: application/json" \
  -d '{
    "table": "subscriptions",
    "payload": {
      "id": 5,
      "tenant_id": 3,
      "plan_name": "Enterprise Custom",
      "status": "active",
      "billing_cycle": "annual",
      "plan_amount": "custom_pricing",
      "started_at": "2026-03-01T00:00:00Z",
      "renews_at": "2027-03-01T00:00:00Z"
    }
  }' | python3 -m json.tool
```

**Expected:** `PENDING_REVIEW`. Shadow column `plan_amount_text TEXT` proposed by LLM. `PENDING_REVIEW` in `schema_migration_log`. RAG context from payload 32's resolution should inform this LLM call — check `rag_context_used` for reference to previous conflict.

---

### Phase B Assertions

```bash
# B1 — Type widenings applied
docker compose exec -T db psql -U postgres -d etl_db \
  -c "SELECT column_name, data_type FROM information_schema.columns
      WHERE table_name IN ('tenants','users')
      AND column_name IN ('website_url','employee_count','email','login_count')
      ORDER BY table_name, column_name;"
# Expected: all 4 = text or bigint

# B2 — All absent columns now exist
docker compose exec -T db psql -U postgres -d etl_db \
  -c "SELECT column_name FROM information_schema.columns
      WHERE table_name = 'tenants'
      AND column_name IN ('stripe_customer_id','trial_ends_at','metadata')
      ORDER BY column_name;"
# Expected: 3 rows

docker compose exec -T db psql -U postgres -d etl_db \
  -c "SELECT column_name FROM information_schema.columns
      WHERE table_name = 'users'
      AND column_name IN ('avatar_url','last_ip_address','mfa_enabled','preferences')
      ORDER BY column_name;"
# Expected: 4 rows

# B3 — LLM generated entries
docker compose exec -T db psql -U postgres -d etl_db \
  -c "SELECT table_name, ddl_statement, llm_generated FROM schema_migration_log
      WHERE llm_generated = true ORDER BY applied_at;"
# Expected: entries for metadata, properties, preferences, plan_features, amount_due_text, plan_amount_text

# B4 — PENDING_REVIEW entries
docker compose exec -T db psql -U postgres -d etl_db \
  -c "SELECT table_name, ddl_statement, status FROM schema_migration_log
      WHERE status = 'PENDING_REVIEW';"
# Expected: 2 rows

# B5 — RAG context non-empty on LLM calls
docker compose exec -T db psql -U postgres -d etl_db \
  -c "SELECT table_name, ddl_statement,
             rag_context_used IS NOT NULL AS has_rag_context
      FROM schema_migration_log
      WHERE llm_generated = true
      ORDER BY applied_at;"
# Expected: all 6 LLM entries have has_rag_context = true

# B6 — Stale absence counts after Phase B
docker compose exec -T db psql -U postgres -d etl_db \
  -c "SELECT table_name, column_name, status FROM column_presence_log
      WHERE column_name IN ('internal_notes','legacy_crm_id','timezone_deprecated','temp_password_flag')
      ORDER BY table_name, column_name;"
# If absence count >= 20 for any column — STALE_COLUMN_CANDIDATE should be set
```

**Pause 10 seconds before Phase C:**
```bash
sleep 10
```

---

## Phase C — Adversarial & Concurrent Stress (Payloads 34–46)

**Goal:** Edge cases, constraint violations, FCFS queue under 10-way concurrent load.
**LLM calls expected:** 0 (adversarial) + 0 (concurrent — all scalar NEW fields)
**Embedding calls expected:** ~39

---

### Sub-phase C1 — Edge Case Payloads (Payloads 34–38)

### Payload 34 — events, minimal payload (NULL binding test)

```bash
curl -s -X POST http://localhost:8000/ingest/sync \
  -H "Content-Type: application/json" \
  -d '{
    "table": "events",
    "payload": {
      "id": 4,
      "user_id": 17,
      "event_type": "account.suspended"
    }
  }' | python3 -m json.tool
```

**Expected:** `SUCCESS`. `tenant_id`, `occurred_at`, `session_id`, `ip_address`, `platform`, `properties` all bound as NULL. No drift — all columns already exist.

---

### Payload 35 — tenants, extremely long website_url (large value INSERT)

```bash
curl -s -X POST http://localhost:8000/ingest/sync \
  -H "Content-Type: application/json" \
  -d '{
    "table": "tenants",
    "payload": {
      "id": 5,
      "company_name": "Nuvostra",
      "domain": "nuvostra.example",
      "billing_email": "ops-billing@nuvostra.example",
      "plan_tier": "growth",
      "account_status": "active",
      "website_url": "https://nuvostra.example/platform/analytics/enterprise/dashboard/reporting/custom-views/financial-overview/q1-2026/breakdown-by-tenant/export?format=pdf&include_charts=true&date_range=90d&currency=GBP&locale=en-GB&auth_token=preview_only",
      "employee_count": 195,
      "country_code": "GB",
      "created_at": "2023-11-30T08:00:00Z",
      "updated_at": "2026-03-22T10:30:00Z"
    }
  }' | python3 -m json.tool
```

**Expected:** `SUCCESS`. Column is already `TEXT` from payload 16 widening. Long value inserts cleanly. No drift.

---

### Payload 36 — users, duplicate email (CONSTRAINT_VIOLATION → DLQ bypass)

```bash
curl -s -X POST http://localhost:8000/ingest/sync \
  -H "Content-Type: application/json" \
  -d '{
    "table": "users",
    "payload": {
      "id": 200,
      "tenant_id": 2,
      "full_name": "Duplicate Account",
      "email": "marcus@loopkit.example",
      "role": "member",
      "account_status": "active",
      "email_verified": false,
      "login_count": 0,
      "created_at": "2026-03-22T10:00:00Z",
      "updated_at": "2026-03-22T10:00:00Z"
    }
  }' | python3 -m json.tool
```

**Expected:** DLQ. PostgreSQL error `23505` unique violation. HealingAgent bypass condition fires — no retries. `retry_count: 0` in `dlq_ingestion_failures`.

**Verify:**
```bash
docker compose exec -T db psql -U postgres -d etl_db \
  -c "SELECT target_table, failure_reason, retry_count, pg_error_message
      FROM dlq_ingestion_failures
      ORDER BY failed_at DESC LIMIT 1;"
# Expected: retry_count = 0, pg_error_message contains '23505' or 'unique'
```

---

### Payload 37 — invoices, explicit null amount_due (NULL on NUMERIC column)

```bash
curl -s -X POST http://localhost:8000/ingest/sync \
  -H "Content-Type: application/json" \
  -d '{
    "table": "invoices",
    "payload": {
      "id": 4,
      "subscription_id": 1,
      "tenant_id": 1,
      "amount_due": null,
      "status": "draft",
      "issued_at": "2026-03-22T00:00:00Z",
      "due_at": "2026-04-05T00:00:00Z"
    }
  }' | python3 -m json.tool
```

**Expected:** `SUCCESS`. `amount_due` bound as NULL. No drift. Row inserted cleanly.

---

### Payload 38 — events, deeply nested properties into existing JSONB column

```bash
curl -s -X POST http://localhost:8000/ingest/sync \
  -H "Content-Type: application/json" \
  -d '{
    "table": "events",
    "payload": {
      "id": 5,
      "user_id": 1,
      "tenant_id": 1,
      "event_type": "dashboard.customised",
      "occurred_at": "2026-03-22T08:50:00Z",
      "session_id": "sess_2h5m4oZrTu",
      "properties": {
        "widget": "revenue_chart",
        "action": "filter_applied",
        "context": {
          "view": "executive",
          "sub_view": "breakdown",
          "panel": {
            "id": "panel_rev_001",
            "position": {"x": 0, "y": 1},
            "config": {"collapsed": false, "pinned": true}
          }
        }
      }
    }
  }' | python3 -m json.tool
```

**Expected:** `SUCCESS`. `properties` column already `JSONB`. No drift. Deep nested value stored cleanly.

---

### Sub-phase C2 — Concurrent FCFS Stress (Payloads 39–48, 10 simultaneous)

**10 simultaneous POST requests to `subscriptions`. Each adds a different new column.**
**All must be fired at the same time. Use a bash subshell with background processes.**

Record start time before firing:

```bash
echo "Concurrent phase start: $(date -u +%Y-%m-%dT%H:%M:%SZ)"
START_TIME=$(date +%s%N)
```

Fire all 10 simultaneously:

```bash
curl -s -X POST http://localhost:8000/ingest/sync \
  -H "Content-Type: application/json" \
  -d '{"table":"subscriptions","payload":{"id":6,"tenant_id":1,"plan_name":"Enterprise Plus","status":"active","billing_cycle":"annual","plan_amount":24000.00,"started_at":"2026-01-01T00:00:00Z","renews_at":"2027-01-01T00:00:00Z","discount_code":"ENTERPRISE10"}}' \
  > /tmp/concurrent_1.json &

curl -s -X POST http://localhost:8000/ingest/sync \
  -H "Content-Type: application/json" \
  -d '{"table":"subscriptions","payload":{"id":7,"tenant_id":2,"plan_name":"Growth Monthly","status":"active","billing_cycle":"monthly","plan_amount":299.00,"started_at":"2026-01-01T00:00:00Z","renews_at":"2026-04-01T00:00:00Z","trial_extended_at":"2026-02-01T00:00:00Z"}}' \
  > /tmp/concurrent_2.json &

curl -s -X POST http://localhost:8000/ingest/sync \
  -H "Content-Type: application/json" \
  -d '{"table":"subscriptions","payload":{"id":8,"tenant_id":5,"plan_name":"Growth Annual","status":"active","billing_cycle":"annual","plan_amount":2988.00,"started_at":"2026-01-01T00:00:00Z","renews_at":"2027-01-01T00:00:00Z","mrr_amount":249.00}}' \
  > /tmp/concurrent_3.json &

curl -s -X POST http://localhost:8000/ingest/sync \
  -H "Content-Type: application/json" \
  -d '{"table":"subscriptions","payload":{"id":9,"tenant_id":4,"plan_name":"Enterprise Plus","status":"cancelled","billing_cycle":"annual","plan_amount":24000.00,"started_at":"2022-07-20T00:00:00Z","renews_at":"2026-07-20T00:00:00Z","churned_at":"2026-02-28T00:00:00Z"}}' \
  > /tmp/concurrent_4.json &

curl -s -X POST http://localhost:8000/ingest/sync \
  -H "Content-Type: application/json" \
  -d '{"table":"subscriptions","payload":{"id":10,"tenant_id":1,"plan_name":"Enterprise Plus","status":"active","billing_cycle":"annual","plan_amount":24000.00,"started_at":"2026-01-01T00:00:00Z","renews_at":"2027-01-01T00:00:00Z","referral_source":"partner_channel"}}' \
  > /tmp/concurrent_5.json &

curl -s -X POST http://localhost:8000/ingest/sync \
  -H "Content-Type: application/json" \
  -d '{"table":"subscriptions","payload":{"id":11,"tenant_id":2,"plan_name":"Growth Monthly","status":"active","billing_cycle":"monthly","plan_amount":299.00,"started_at":"2026-01-01T00:00:00Z","renews_at":"2026-04-01T00:00:00Z","contract_url":"https://contracts.loopkit.example/sub_growth_2026.pdf"}}' \
  > /tmp/concurrent_6.json &

curl -s -X POST http://localhost:8000/ingest/sync \
  -H "Content-Type: application/json" \
  -d '{"table":"subscriptions","payload":{"id":12,"tenant_id":5,"plan_name":"Growth Annual","status":"active","billing_cycle":"annual","plan_amount":2988.00,"started_at":"2026-01-01T00:00:00Z","renews_at":"2027-01-01T00:00:00Z","auto_renew":true}}' \
  > /tmp/concurrent_7.json &

curl -s -X POST http://localhost:8000/ingest/sync \
  -H "Content-Type: application/json" \
  -d '{"table":"subscriptions","payload":{"id":13,"tenant_id":3,"plan_name":"Starter Monthly","status":"active","billing_cycle":"monthly","plan_amount":49.00,"started_at":"2025-09-01T00:00:00Z","renews_at":"2026-04-01T00:00:00Z","next_invoice_at":"2026-04-01T00:00:00Z"}}' \
  > /tmp/concurrent_8.json &

curl -s -X POST http://localhost:8000/ingest/sync \
  -H "Content-Type: application/json" \
  -d '{"table":"subscriptions","payload":{"id":14,"tenant_id":1,"plan_name":"Enterprise Plus","status":"active","billing_cycle":"annual","plan_amount":24000.00,"started_at":"2026-01-01T00:00:00Z","renews_at":"2027-01-01T00:00:00Z","seat_count":500}}' \
  > /tmp/concurrent_9.json &

curl -s -X POST http://localhost:8000/ingest/sync \
  -H "Content-Type: application/json" \
  -d '{"table":"subscriptions","payload":{"id":15,"tenant_id":5,"plan_name":"Growth Annual","status":"active","billing_cycle":"annual","plan_amount":2988.00,"started_at":"2026-01-01T00:00:00Z","renews_at":"2027-01-01T00:00:00Z","notes":"Auto-upgraded from monthly. Customer requested annual lock-in."}}' \
  > /tmp/concurrent_10.json &

wait
END_TIME=$(date +%s%N)
echo "Concurrent phase end: $(date -u +%Y-%m-%dT%H:%M:%SZ)"
WALL_MS=$(( (END_TIME - START_TIME) / 1000000 ))
echo "Total wall clock time: ${WALL_MS}ms"
```

Read all responses:

```bash
for i in $(seq 1 10); do
  echo "=== Request $i ==="
  cat /tmp/concurrent_$i.json
done
```

---

### Sub-phase C2 Assertions

```bash
# C1 — All 10 new columns exist exactly once in subscriptions
docker compose exec -T db psql -U postgres -d etl_db \
  -c "SELECT column_name FROM information_schema.columns
      WHERE table_name = 'subscriptions'
      AND column_name IN (
        'discount_code','trial_extended_at','mrr_amount','churned_at',
        'referral_source','contract_url','auto_renew','next_invoice_at',
        'seat_count','notes'
      )
      ORDER BY column_name;"
# Expected: all 10 present

# C2 — No duplicate DDL entries for any of the 10 columns
docker compose exec -T db psql -U postgres -d etl_db \
  -c "SELECT ddl_statement, COUNT(*) as cnt
      FROM schema_migration_log
      WHERE table_name = 'subscriptions'
      AND applied_at >= NOW() - INTERVAL '10 minutes'
      GROUP BY ddl_statement
      HAVING COUNT(*) > 1;"
# Expected: 0 rows — no duplicates

# C3 — All 10 concurrent requests returned SUCCESS
# Check /tmp/concurrent_*.json — all should have terminal_status SUCCESS

# C4 — All 10 rows inserted into subscriptions (ids 6-15)
docker compose exec -T db psql -U postgres -d etl_db \
  -c "SELECT id FROM subscriptions WHERE id BETWEEN 6 AND 15 ORDER BY id;"
# Expected: 10 rows

# C5 — DDL applied_at ordering shows serialization
docker compose exec -T db psql -U postgres -d etl_db \
  -c "SELECT ddl_statement, applied_at
      FROM schema_migration_log
      WHERE table_name = 'subscriptions'
      AND applied_at >= NOW() - INTERVAL '10 minutes'
      ORDER BY applied_at;"
# Each DDL entry should have a distinct applied_at — confirms FCFS serialization

# C6 — Duplicate email DLQ record (from payload 36)
docker compose exec -T db psql -U postgres -d etl_db \
  -c "SELECT target_table, failure_reason, retry_count
      FROM dlq_ingestion_failures;"
# Expected: 1 row, retry_count = 0
```

**Pause 10 seconds before Phase D:**
```bash
sleep 10
```

---

## Phase D — Stale Detection & Semantic Graph Verification (Payloads 47–50)

**Goal:** Trigger stale column flags. Verify semantic graph quality across all 5 tables.
**LLM calls expected:** 0
**Embedding calls expected:** ~12

---

### Payloads 47–48 — tenants, clean (stale acceleration)

### Payload 47:
```bash
curl -s -X POST http://localhost:8000/ingest/sync \
  -H "Content-Type: application/json" \
  -d '{
    "table": "tenants",
    "payload": {
      "id": 2,
      "company_name": "Loopkit",
      "domain": "loopkit.example",
      "billing_email": "finance@loopkit.example",
      "plan_tier": "growth",
      "account_status": "active",
      "stripe_customer_id": "cus_Lk9nY3ghIJK",
      "trial_ends_at": null,
      "created_at": "2024-01-08T17:45:00Z",
      "updated_at": "2026-03-22T14:00:00Z"
    }
  }' | python3 -m json.tool
```

### Payload 48:
```bash
curl -s -X POST http://localhost:8000/ingest/sync \
  -H "Content-Type: application/json" \
  -d '{
    "table": "tenants",
    "payload": {
      "id": 5,
      "company_name": "Nuvostra",
      "domain": "nuvostra.example",
      "billing_email": "ops-billing@nuvostra.example",
      "plan_tier": "growth",
      "account_status": "active",
      "stripe_customer_id": "cus_Mn2pZ4ijLMN",
      "created_at": "2023-11-30T08:00:00Z",
      "updated_at": "2026-03-22T14:05:00Z"
    }
  }' | python3 -m json.tool
```

---

### Payloads 49–50 — users, clean (stale acceleration)

### Payload 49:
```bash
curl -s -X POST http://localhost:8000/ingest/sync \
  -H "Content-Type: application/json" \
  -d '{
    "table": "users",
    "payload": {
      "id": 10,
      "tenant_id": 2,
      "full_name": "Dev Patel",
      "email": "dev.patel@loopkit.example",
      "role": "member",
      "account_status": "active",
      "email_verified": true,
      "login_count": 234,
      "mfa_enabled": true,
      "avatar_url": "https://avatars.loopkit.example/dev-patel.png",
      "last_login_at": "2026-03-22T11:11:00Z",
      "created_at": "2024-03-14T08:00:00Z",
      "updated_at": "2026-03-22T11:11:00Z"
    }
  }' | python3 -m json.tool
```

### Payload 50:
```bash
curl -s -X POST http://localhost:8000/ingest/sync \
  -H "Content-Type: application/json" \
  -d '{
    "table": "users",
    "payload": {
      "id": 23,
      "tenant_id": 5,
      "full_name": "Yasmin Al-Rashid",
      "email": "y.alrashid@nuvostra.example",
      "role": "member",
      "account_status": "active",
      "email_verified": true,
      "login_count": 378,
      "mfa_enabled": false,
      "last_login_at": "2026-03-22T08:30:00Z",
      "created_at": "2024-02-14T09:00:00Z",
      "updated_at": "2026-03-22T08:30:00Z"
    }
  }' | python3 -m json.tool
```

---

### Phase D Assertions

```bash
# D1 — Stale column flags fired
docker compose exec -T db psql -U postgres -d etl_db \
  -c "SELECT table_name, column_name, status
      FROM column_presence_log
      WHERE column_name IN ('internal_notes','legacy_crm_id','timezone_deprecated','temp_password_flag')
      ORDER BY table_name, column_name;"
# Expected: status = STALE_COLUMN_CANDIDATE for all 4
# If not all flagged — record actual absence counts for each column

# D2 — Semantic graph quality
docker compose exec -T db psql -U postgres -d etl_db \
  -c "SELECT source_table, source_column, related_table, related_column,
             relationship_type, confidence
      FROM vector_semantic_graph
      ORDER BY confidence DESC;"
# Check for:
# - subscriptions.tenant_id → tenants.id (INFERRED_FK)
# - events.user_id → users.id (INFERRED_FK)
# - events.tenant_id → tenants.id (INFERRED_FK)
# - invoices.subscription_id → subscriptions.id (INFERRED_FK)
# - invoices.tenant_id → tenants.id (INFERRED_FK)
# - users.tenant_id → tenants.id (INFERRED_FK)
# - ZERO self-referential hints (source_table = related_table)

# D3 — No self-referential hints (Bug 2 fix verification)
docker compose exec -T db psql -U postgres -d etl_db \
  -c "SELECT COUNT(*) FROM vector_semantic_graph
      WHERE source_table = related_table;"
# Expected: 0

# D4 — Full system table state
docker compose exec -T db psql -U postgres -d etl_db \
  -c "SELECT COUNT(*) FROM schema_migration_log;"

docker compose exec -T db psql -U postgres -d etl_db \
  -c "SELECT COUNT(*) FROM vector_drift_memory;"

docker compose exec -T db psql -U postgres -d etl_db \
  -c "SELECT COUNT(*) FROM dlq_ingestion_failures;"

docker compose exec -T db psql -U postgres -d etl_db \
  -c "SELECT record_type, COUNT(*) FROM vector_drift_memory GROUP BY record_type ORDER BY record_type;"
```

---

## Stop Log Capture

After all assertions are complete, stop the background log processes:

```bash
# Kill background log capture
kill %1 %2 2>/dev/null
# Or find and kill by process name
pkill -f "docker compose logs"
```

Extract warnings and errors from captured logs:

```bash
# App container errors and warnings
grep -iE "error|warning|exception|traceback|429|failed" logs/stress_app.log \
  > logs/stress_app_warnings.log
echo "App warnings/errors: $(wc -l < logs/stress_app_warnings.log) lines"

# DB container errors and warnings
grep -iE "error|warning|fatal|lock|deadlock" logs/stress_db.log \
  > logs/stress_db_warnings.log
echo "DB warnings/errors: $(wc -l < logs/stress_db_warnings.log) lines"
```

---

## Report Structure

Write to `reports/latest_scenario_report.md`. Sections in order:

**1. Run Summary**
- Date and time of run
- Total payloads sent
- Total wall clock time
- Overall result: ALL PASS / STOPPED AT PAYLOAD N
- STALE_COLUMN_THRESHOLD used: 20

**2. Phase Summary Table**

| Phase | Payloads | LLM Calls | Embed Calls | Avg Latency | Result |
|---|---|---|---|---|---|
| A — Baseline | 1–15 | 0 | ~45 | Xms | PASS/FAIL |
| B — Drift | 16–33 | 6 | ~54 | Xms | PASS/FAIL |
| C — Adversarial | 34–38 | 0 | ~15 | Xms | PASS/FAIL |
| C2 — Concurrent | 39–48 | 0 | ~30 | Wall: Xms | PASS/FAIL |
| D — Stale/Semantic | 47–50 | 0 | ~12 | Xms | PASS/FAIL |

**3. Per-Payload Log**
Every payload: number, table, latency, terminal status, drift type, LLM called Y/N.

**4. Performance Metrics**
- Average latency by path: NO_DRIFT / scalar drift / LLM path
- Peak latency: which payload, what caused it
- Concurrent phase wall clock time
- Total Groq calls, total Gemini embedding calls

**5. Drift Audit**
Every `schema_migration_log` entry: table, DDL, drift type, LLM generated Y/N, semantic note, status.

**6. RAG Quality Log**
For every LLM call (payloads 28–33): what `rag_context_used` contained, whether it was relevant to the decision made.

**7. Semantic Graph Audit**
All `vector_semantic_graph` entries: source, target, relationship type, confidence. Flag any self-referential entries or missing expected FK hints.

**8. DLQ Log**
All `dlq_ingestion_failures` entries with failure reason, retry count, and pg error message.

**9. Stale Column Log**
`column_presence_log` final state for all 4 stale columns — absence count and status.

**10. Docker Warning Log**
All lines from `logs/stress_app_warnings.log` and `logs/stress_db_warnings.log`.

---

## Handoff Entry Template

Show to developer for approval before writing to `HANDOFF.md`:

```markdown
## Handoff Entry 14
**Date:** YYYY-MM-DD
**Agent Platform:** [Platform]
**Account Used:** [Account]
**Task Completed:** SaaS Stress Test — All 4 Phases
**Status:** COMPLETE | STOPPED AT PAYLOAD N

### Files Created
- `reports/latest_scenario_report.md` — full stress test report
- `logs/stress_app.log` — full app container log for test duration
- `logs/stress_db.log` — full DB container log for test duration
- `logs/stress_app_warnings.log` — extracted errors and warnings from app
- `logs/stress_db_warnings.log` — extracted errors and warnings from DB

### Files Modified
- `.env` — STALE_COLUMN_THRESHOLD changed from 100 to 20 for test run

### Current Module State
[Phase summary table from report]

### Decisions Made (Deviations from AGENT.md)
None — stress test execution only.

### Blockers / Unresolved Questions
[Any FAIL payloads with detail]
[Stale flag status — fired or not, actual counts]
[Semantic graph hits vs misses]
[Any 429 rate limit events]
[2 PENDING_REVIEW entries in schema_migration_log — await developer manual approval]

### Next Task
Awaiting developer instruction.
Suggested: restore STALE_COLUMN_THRESHOLD to 100 in .env,
approve or reject PENDING_REVIEW shadow columns in schema_migration_log,
review semantic graph FK hints for accuracy.
```

# Results: integration scenarios and stress test

**The stress test is incomplete.** It stopped at payload 30, because no LLM provider answered any more, and it was decided
not to repeat it. The remaining payloads were skipped. 30 of the plan's
52 requests were sent (the plan numbers 47 and 48 twice). Of these, 9 ended as the plan expects and 21 did not.
Every mismatch is explained below; the expectations in [stress-test-plan.md](stress-test-plan.md) were not changed to fit.

| Part | Result |
|---|---|
| Integration scenarios, fake LLM providers | 16 of 16 passed |
| Stress test, payloads 1–30, real providers | 9 as expected, 21 not |
| Stress test, payloads 31–38, the 10 concurrent ones, 47–50 | **not sent** |

## What the stress test showed

- **No stored value differed from what was sent.** All 10 stored rows were read back and compared.
- **19 payloads were refused because the plan contradicts its own seed data.** They repeat a domain or an e-mail address that is
  UNIQUE. The engine did the right thing: it found the drift, ran the DDL and put the payload in the DLQ. The plan has to be corrected.
- **`amount_due` became `double precision`.** This is a gap in the engine: the rule for money columns matches `plan_amount`, not `amount_due`.
- **Without a working LLM provider, nested fields end in the DLQ.** The payload is kept there, nothing is lost, and no column is created.
- **A payload takes about 7 s even without drift.** The memory step makes one embedding call for every key of the payload, drift or not.

## Integration scenarios

Run on 2026-12-29 against a real API and a real worker process on the host, with a database and a Redis database of their own.
The LLM and embedding providers were fakes, so that failures could be caused on purpose.

| Scenario | Result |
|---|---|
| The same record as `flat_json`, `nested_json` and `event_stream` gives the same row | passed |
| A number that JSON parsing would round gets 422 in all three formats | passed |
| Jobs spread over 4 workers; all jobs of one table go to one worker | passed |
| 12 concurrent payloads for one table: 12 rows, one ALTER per new column | passed |
| Queue empty afterwards | passed |
| Worker killed (SIGKILL) in the DDL step: job recovered, stored once, 6.3 s after the restart (`JOB_RECLAIM_IDLE_S=6`) | passed |
| Response headers of the read API | passed |
| Circuit breakers open after 5 failures | passed |
| Breakers close after the cooldown (`gemini_llm` stays open while Groq answers, because nothing calls it) | passed |
| CLI approval without `--yes` and without a terminal is refused | passed |
| CLI approve runs the change; reject does not | passed |
| CLI `dlq resolve` | passed |
| Database unreachable: job accepted (202), retried, stored once; reads give 503, then 200 | passed |
| Redis hanging: every request is answered within 15 s | passed |
| Redis hanging: ingest is refused with 503 after 4 s, not lost silently | passed |
| Redis back: the worker consumes again | passed |

## Stress test

### 1. Run summary

- 2026-12-29, 09:16 to 09:24 IST, about 8 minutes. API and worker on the host, database `etl_stress`, Redis DB 14.
- Requests sent: 31 (30 payloads and one retry of payload 30).
- Overall result: **STOPPED AT PAYLOAD 30**. `STALE_COLUMN_THRESHOLD`: 20.
- Groq refused every call: 401, the key has expired. Gemini (`gemini-3.5-flash`) took over, answered twice, then ran into its
  45 s limit, then answered 429: the free tier allows 20 requests per day for the model. The quota message names the model `gemini-3.6-flash`.

### 2. Phases

| Phase | Payloads | Sent | LLM payloads | Embedding calls | Average | Result |
|---|---|---|---|---|---|---|
| A, baseline | 1–15 | 15 | 0 | 163 | 7,360 ms | FAIL: 11 of 15 differ |
| B, drift | 16–33 | 15 of 18 | 3 | 177 | 13,764 ms | FAIL, unfinished: 10 of 15 differ |
| C, adversarial | 34–38 | 0 | – | – | – | NOT RUN |
| C2, concurrent | 39–48 | 0 | – | – | – | NOT RUN |
| D, stale and semantic | 47–50 | 0 | – | – | – | NOT RUN |

### 3. Payloads

The plan expects `SUCCESS` for each of these.

| # | Table | Drift found | LLM | Time | Status | As expected? |
|---|---|---|---|---|---|---|
| 1 | tenants | none | no | 7,560 ms | DLQ | **No**: row refused by a UNIQUE constraint: the plan reuses a domain from the seed data |
| 2 | tenants | none | no | 7,057 ms | DLQ | **No**: row refused by a UNIQUE constraint: the plan reuses a domain from the seed data |
| 3 | tenants | none | no | 8,061 ms | DLQ | **No**: row refused by a UNIQUE constraint: the plan reuses a domain from the seed data |
| 4 | tenants | none | no | 7,058 ms | DLQ | **No**: row refused by a UNIQUE constraint: the plan reuses a domain from the seed data |
| 5 | tenants | none | no | 7,557 ms | DLQ | **No**: row refused by a UNIQUE constraint: the plan reuses a domain from the seed data |
| 6 | users | none | no | 7,558 ms | DLQ | **No**: row refused by a UNIQUE constraint: the plan reuses an e-mail address from the seed data |
| 7 | users | none | no | 8,062 ms | DLQ | **No**: row refused by a UNIQUE constraint: the plan reuses an e-mail address from the seed data |
| 8 | users | none | no | 7,563 ms | DLQ | **No**: row refused by a UNIQUE constraint: the plan reuses an e-mail address from the seed data |
| 9 | users | none | no | 7,059 ms | DLQ | **No**: row refused by a UNIQUE constraint: the plan reuses an e-mail address from the seed data |
| 10 | users | none | no | 7,057 ms | DLQ | **No**: row refused by a UNIQUE constraint: the plan reuses an e-mail address from the seed data |
| 11 | subscriptions | NEW_SCALAR: tenant_id, plan_name, status, billing_cycle, plan_amount, started_at, renews_at | no | 10,079 ms | SUCCESS | yes |
| 12 | subscriptions | none | no | 5,053 ms | SUCCESS | yes |
| 13 | subscriptions | none | no | 5,558 ms | SUCCESS | yes |
| 14 | events | NEW_SCALAR: user_id, tenant_id, event_type, occurred_at | no | 6,556 ms | SUCCESS | yes |
| 15 | invoices | NEW_SCALAR: subscription_id, tenant_id, amount_due, status, issued_at, due_at | no | 8,560 ms | SUCCESS | **No**: row stored, but `amount_due` became `double precision`, the plan expects `NUMERIC(18,4)`: the naming rule covers names that end in `_amount` |
| 16 | tenants | none | no | 7,559 ms | DLQ | **No**: row refused by a UNIQUE constraint: the plan reuses a domain from the seed data |
| 17 | tenants | TYPE_WIDENING: employee_count | no | 7,560 ms | DLQ | **No**: row refused by a UNIQUE constraint: the plan reuses a domain from the seed data; the DDL was applied and stays |
| 18 | users | none | no | 6,563 ms | SUCCESS | yes |
| 19 | users | TYPE_WIDENING: login_count | no | 7,559 ms | DLQ | **No**: row refused by a UNIQUE constraint: the plan reuses an e-mail address from the seed data; the DDL was applied and stays |
| 20 | tenants | NEW_SCALAR: stripe_customer_id | no | 6,066 ms | DLQ | **No**: row refused by a UNIQUE constraint: the plan reuses a domain from the seed data; the DDL was applied and stays |
| 21 | tenants | NEW_SCALAR: trial_ends_at | no | 6,059 ms | DLQ | **No**: row refused by a UNIQUE constraint: the plan reuses a domain from the seed data; the DDL was applied and stays |
| 22 | users | NEW_SCALAR: avatar_url | no | 7,064 ms | DLQ | **No**: row refused by a UNIQUE constraint: the plan reuses an e-mail address from the seed data; the DDL was applied and stays |
| 23 | users | NEW_SCALAR: last_ip_address | no | 8,062 ms | DLQ | **No**: row refused by a UNIQUE constraint: the plan reuses an e-mail address from the seed data; the DDL was applied and stays |
| 24 | users | NEW_SCALAR: mfa_enabled | no | 7,057 ms | DLQ | **No**: row refused by a UNIQUE constraint: the plan reuses an e-mail address from the seed data; the DDL was applied and stays |
| 25 | subscriptions | NEW_SCALAR: cancelled_at, cancellation_reason | no | 7,560 ms | SUCCESS | yes |
| 26 | events | NEW_SCALAR: session_id, ip_address, platform | no | 7,059 ms | SUCCESS | yes |
| 27 | invoices | NEW_SCALAR: paid_at, payment_method | no | 7,562 ms | SUCCESS | yes |
| 28 | tenants | NEW_NESTED: metadata | yes | 21,087 ms | DLQ | **No**: row refused by a UNIQUE constraint: the plan reuses a domain from the seed data; the DDL was applied and stays |
| 29 | events | NEW_NESTED: properties | yes | 40,924 ms | SUCCESS | yes |
| 30 | users | NEW_NESTED: preferences | yes | 58,917 ms | DLQ | **No**: no provider answered: Groq 401, Gemini 504 after 45 s; `preferences` was not created |
| 30, retry | users | NEW_NESTED: preferences | yes | 13,573 ms | DLQ | **No**: no provider answered: Groq 401, Gemini 429 (daily quota); `preferences` was not created |

### 4. Performance

| Path | Payloads | Average |
|---|---|---|
| No drift | 14 | 7,095 ms |
| New scalar or wider type | 13 | 7,446 ms |
| LLM | 4 | 33,625 ms |

- Slowest: payload 30, 58,917 ms, waiting for Gemini until its time limit.
- Calls: Groq 4 (all failed), Gemini LLM 4 (2 answered), Gemini embedding 340 (all answered).
- The concurrent phase was not run.

### 5. Schema changes

All 33 entries of `schema_migration_log` have the status shown; no DDL appears twice.

| Id | DDL | Drift type | LLM | Status |
|---|---|---|---|---|
| 1 | `ALTER TABLE subscriptions ADD COLUMN tenant_id BIGINT` | ADDITIVE_SCALAR | no | APPLIED |
| 2 | `ALTER TABLE subscriptions ADD COLUMN plan_name TEXT` | ADDITIVE_SCALAR | no | APPLIED |
| 3 | `ALTER TABLE subscriptions ADD COLUMN status TEXT` | ADDITIVE_SCALAR | no | APPLIED |
| 4 | `ALTER TABLE subscriptions ADD COLUMN billing_cycle TEXT` | ADDITIVE_SCALAR | no | APPLIED |
| 5 | `ALTER TABLE subscriptions ADD COLUMN plan_amount NUMERIC(18,4)` | ADDITIVE_SCALAR | no | APPLIED |
| 6 | `ALTER TABLE subscriptions ADD COLUMN started_at TIMESTAMPTZ` | ADDITIVE_SCALAR | no | APPLIED |
| 7 | `ALTER TABLE subscriptions ADD COLUMN renews_at TIMESTAMPTZ` | ADDITIVE_SCALAR | no | APPLIED |
| 8 | `ALTER TABLE events ADD COLUMN user_id BIGINT` | ADDITIVE_SCALAR | no | APPLIED |
| 9 | `ALTER TABLE events ADD COLUMN tenant_id BIGINT` | ADDITIVE_SCALAR | no | APPLIED |
| 10 | `ALTER TABLE events ADD COLUMN event_type TEXT` | ADDITIVE_SCALAR | no | APPLIED |
| 11 | `ALTER TABLE events ADD COLUMN occurred_at TIMESTAMPTZ` | ADDITIVE_SCALAR | no | APPLIED |
| 12 | `ALTER TABLE invoices ADD COLUMN subscription_id BIGINT` | ADDITIVE_SCALAR | no | APPLIED |
| 13 | `ALTER TABLE invoices ADD COLUMN tenant_id BIGINT` | ADDITIVE_SCALAR | no | APPLIED |
| 14 | `ALTER TABLE invoices ADD COLUMN amount_due DOUBLE PRECISION` | ADDITIVE_SCALAR | no | APPLIED |
| 15 | `ALTER TABLE invoices ADD COLUMN status TEXT` | ADDITIVE_SCALAR | no | APPLIED |
| 16 | `ALTER TABLE invoices ADD COLUMN issued_at TIMESTAMPTZ` | ADDITIVE_SCALAR | no | APPLIED |
| 17 | `ALTER TABLE invoices ADD COLUMN due_at TIMESTAMPTZ` | ADDITIVE_SCALAR | no | APPLIED |
| 18 | `ALTER TABLE tenants ALTER COLUMN employee_count TYPE BIGINT` | TYPE_WIDENING | no | APPLIED |
| 19 | `ALTER TABLE users ALTER COLUMN login_count TYPE BIGINT` | TYPE_WIDENING | no | APPLIED |
| 20 | `ALTER TABLE tenants ADD COLUMN stripe_customer_id TEXT` | ADDITIVE_SCALAR | no | APPLIED |
| 21 | `ALTER TABLE tenants ADD COLUMN trial_ends_at TIMESTAMPTZ` | ADDITIVE_SCALAR | no | APPLIED |
| 22 | `ALTER TABLE users ADD COLUMN avatar_url TEXT` | ADDITIVE_SCALAR | no | APPLIED |
| 23 | `ALTER TABLE users ADD COLUMN last_ip_address TEXT` | ADDITIVE_SCALAR | no | APPLIED |
| 24 | `ALTER TABLE users ADD COLUMN mfa_enabled BOOLEAN` | ADDITIVE_SCALAR | no | APPLIED |
| 25 | `ALTER TABLE subscriptions ADD COLUMN cancelled_at TIMESTAMPTZ` | ADDITIVE_SCALAR | no | APPLIED |
| 26 | `ALTER TABLE subscriptions ADD COLUMN cancellation_reason TEXT` | ADDITIVE_SCALAR | no | APPLIED |
| 27 | `ALTER TABLE events ADD COLUMN session_id TEXT` | ADDITIVE_SCALAR | no | APPLIED |
| 28 | `ALTER TABLE events ADD COLUMN ip_address TEXT` | ADDITIVE_SCALAR | no | APPLIED |
| 29 | `ALTER TABLE events ADD COLUMN platform TEXT` | ADDITIVE_SCALAR | no | APPLIED |
| 30 | `ALTER TABLE invoices ADD COLUMN paid_at TIMESTAMPTZ` | ADDITIVE_SCALAR | no | APPLIED |
| 31 | `ALTER TABLE invoices ADD COLUMN payment_method TEXT` | ADDITIVE_SCALAR | no | APPLIED |
| 32 | `ALTER TABLE tenants ADD COLUMN metadata JSONB` | JSONB_FALLBACK | yes | APPLIED |
| 33 | `ALTER TABLE events ADD COLUMN properties JSONB` | JSONB_FALLBACK | yes | APPLIED |

### 6. Context given to the LLM

| Payload | Examples found | Useful? |
|---|---|---|
| 28, `tenants.metadata` | 1: the event `tenants.plan_tier: TEXT → DLQ` (0.78) | No. A text column says nothing about a nested object |
| 29, `events.properties` | 3: `events.tenant_id` (0.76), a snapshot of `events` (0.75), `events.session_id` (0.75); 2 graph hints | Partly. The snapshot shows the table; none of them is a nested field |

Both answers were `JSONB`, as expected. For payload 30 no answer came. Payloads 31–33 were not sent.

### 7. Semantic graph

| Source | Target | Type | Confidence |
|---|---|---|---|
| events.tenant_id | tenants.id | INFERRED_FK | 0.75 |
| events.user_id | users.id | INFERRED_FK | 0.75 |
| users.tenant_id | tenants.id | INFERRED_FK | 0.75 |

No entry points to its own table. The plan also expects `subscriptions.tenant_id`, `invoices.tenant_id` and `invoices.subscription_id`.
They are missing because hints are collected only for a payload that needs the LLM; for these tables those are payloads 31 to 33.

### 8. DLQ

| Table | Reason | Entries | Retries | Error |
|---|---|---|---|---|
| tenants | CONSTRAINT_VIOLATION | 10 | 0 | duplicate key value violates unique constraint "tenants_domain_key" |
| users | CONSTRAINT_VIOLATION | 9 | 0 | duplicate key value violates unique constraint "users_email_key" |
| users | LLM_UNAVAILABLE | 2 | 0 | LLM unavailable for preferences: Both Groq and Gemini failed. Groq: see logs. Gemini: 429 You exceeded your cu |

### 9. Stale columns

| Column | Absent | Status |
|---|---|---|
| tenants.internal_notes | 10 | ACTIVE |
| tenants.legacy_crm_id | 10 | ACTIVE |
| users.temp_password_flag | 12 | ACTIVE |
| users.timezone_deprecated | 12 | ACTIVE |

The threshold of 20 cannot be reached: the whole plan sends only 13 payloads for `tenants` and 14 for `users`. Check D1 will fail as written.

### 10. Warnings and errors in the logs

| Count | Message |
|---|---|
| 19 | INSERT refused by a UNIQUE constraint (`tenants_domain_key` 10, `users_email_key` 9), one warning and one error each |
| 4 | Groq: 401 |
| 1 | Gemini: 504, deadline expired |
| 1 | Gemini: 429, quota exceeded |

## Checks of the plan

| Check | Result |
|---|---|
| A1, the tables exist | passed |
| A2, only new tables in the migration log | cannot be judged: it was evaluated after phase B, which changes `tenants` and `users` as well |
| A3, record types in the memory table | passed |
| A4, stale columns are counted | passed |
| B1, both columns widened to `bigint` | passed |
| B2, new columns exist | failed: `users.preferences` and `subscriptions.plan_features` are missing (payload 30 failed, 31 was not sent) |
| B3 to B5, six LLM entries, two of them waiting for review | not complete: 2 of 6, both with context |
| C1 to C6 | not run |
| D1 to D4 | not run; for D1 and D2 see sections 7 and 9 |

## Never run

- The app and worker images: neither built nor started. API and worker ran on the host.
- Prometheus and Grafana. The alert rule and the panels are checked by tests only, and no PromQL was ever executed.
- The dashboard in a browser. Type check and build pass.
- Groq in this run, except for its refusals.

## The test database

`etl_stress` was left in place. To drop it:

```bash
docker compose -p driftengine exec -T db dropdb -U etl_user etl_stress
```

# DASHBOARD.md — Database Control Panel
## Autonomous Schema Drift & ETL Migration Engine

> Development guide for the first version of the React + Vite dashboard. The checklists at the end are
> done and kept as a record. Since then the redesign (`docs/extended-features/dashboard-spec.md`) added the
> Pipeline, Job Queue and Review Queue pages; approving a type change in the Review Queue runs it, and
> `POST /dashboard/analysis` accepts only `application/json`. The endpoint descriptions here still apply.
> Same repository as the main system.
> Dashboard runs on localhost:9999 directly on the developer machine — no Docker container.
> FastAPI backend runs on localhost:8000 as before.

---

## Table of Contents

- [Repository Structure](#repository-structure)
- [Tech Stack](#tech-stack)
- [Bootstrap Script](#bootstrap-script)
- [FastAPI Changes](#fastapi-changes)
- [Dashboard API Contracts](#dashboard-api-contracts)
- [Frontend Architecture](#frontend-architecture)
- [Page Specifications](#page-specifications)
  - [Overview](#overview-page)
  - [Database Explorer & History](#database-explorer--history-page)
  - [Payload Tester](#payload-tester-page)
  - [Analysis](#analysis-page)
- [Gemini Analysis Contract](#gemini-analysis-contract)
- [CORS Configuration](#cors-configuration)
- [What Agents Must Never Do](#what-agents-must-never-do)
- [Testing Expectations](#testing-expectations)
- [Development Plan & Task Breakdown](#development-plan--task-breakdown)

---

## Repository Structure

Dashboard lives under `dashboard/` in the project root. All frontend code is self-contained there. Backend additions go into the existing `app/` structure.

```
.
├── app/                              ← Existing FastAPI backend (unchanged structure)
│   ├── main.py                       ← Add CORS middleware + include dashboard router
│   └── routers/
│       └── dashboard.py              ← NEW — all dashboard API endpoints
│
├── dashboard/                        ← NEW — React + Vite frontend root
│   ├── index.html
│   ├── vite.config.ts
│   ├── tsconfig.json
│   ├── tailwind.config.ts
│   ├── postcss.config.js
│   ├── package.json
│   └── src/
│       ├── main.tsx                  ← React entry point
│       ├── App.tsx                   ← Router + sidebar layout
│       ├── api/
│       │   └── client.ts             ← Axios/fetch wrapper, base URL = localhost:8000
│       ├── pages/
│       │   ├── Overview.tsx
│       │   ├── ExplorerHistory.tsx
│       │   ├── PayloadTester.tsx
│       │   └── Analysis.tsx
│       ├── components/
│       │   ├── Sidebar.tsx
│       │   ├── RefreshButton.tsx
│       │   ├── DatabaseDropdown.tsx
│       │   ├── TableSelector.tsx
│       │   ├── SchemaView.tsx
│       │   ├── SampleDataView.tsx
│       │   ├── MigrationTimeline.tsx
│       │   ├── DiffView.tsx
│       │   ├── AnalysisCard.tsx
│       │   ├── AnalysisHistory.tsx
│       │   └── StatCard.tsx
│       └── types/
│           └── index.ts              ← All shared TypeScript types
│
└── scripts/
    └── bootstrap_dashboard_db.sql    ← NEW — one-time manual run to create dashboard_db
```

---

## Tech Stack

**Frontend:**
- React 18
- Vite 5
- TypeScript 5
- Tailwind CSS 3
- React Router v6 — client-side routing for sidebar pages
- TanStack Query (React Query) v5 — data fetching, caching, loading states
- Axios — HTTP client for FastAPI calls

**Backend additions:**
- New router: `app/routers/dashboard.py`
- `fastapi.middleware.cors.CORSMiddleware` added to `app/main.py`
- `google-generativeai` already in dependencies — reuse for analysis calls

**No new Python packages required.** No new Docker containers. No new environment variables beyond what already exists.

---

## Bootstrap Script

Developer runs this once manually before starting the dashboard for the first time.

File: `scripts/bootstrap_dashboard_db.sql`

```sql
-- Dashboard DB Bootstrap
-- Run once manually: docker compose exec -T db psql -U etl_user -d etl_db -c "CREATE DATABASE dashboard_db;"
-- Then: docker compose exec -T db psql -U etl_user -d dashboard_db < scripts/bootstrap_dashboard_db.sql

CREATE TABLE IF NOT EXISTS analysis_sessions (
    id                  BIGSERIAL PRIMARY KEY,
    triggered_at        TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    databases_in_context TEXT[]      NOT NULL,
    tables_in_context   TEXT[]      NOT NULL,
    summary             TEXT        NOT NULL,
    full_response       TEXT        NOT NULL,
    input_context       JSONB       NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_analysis_sessions_triggered_at
    ON analysis_sessions (triggered_at DESC);
```

**How to run:**
```bash
# Step 1 — create the database
docker compose exec -T db psql -U etl_user -d etl_db -c "CREATE DATABASE dashboard_db;"

# Step 2 — bootstrap the table
docker compose exec -T db psql -U etl_user -d dashboard_db \
  < scripts/bootstrap_dashboard_db.sql
```

Run these two commands once. The app does not run them automatically on startup.

---

## FastAPI Changes

### `app/main.py`

Two additions only — do not touch anything else in this file:

**1. CORS middleware** — add immediately after `app = FastAPI(...)`:

```python
from fastapi.middleware.cors import CORSMiddleware

app.add_middleware(
    CORSMiddleware,
    allow_origins=["http://localhost:9999"],
    allow_credentials=True,
    allow_methods=["GET", "POST", "PATCH"],
    allow_headers=["*"],
)
```

**2. Include dashboard router** — add after existing router includes:

```python
from app.routers.dashboard import router as dashboard_router
app.include_router(dashboard_router, prefix="/dashboard", tags=["dashboard"])
```

### `app/routers/dashboard.py`

New file. All dashboard endpoints live here. Uses the existing connection pool from `app/db/connection.py`. Uses `google-generativeai` for analysis calls — same SDK already installed.

---

## Dashboard API Contracts

All endpoints are prefixed `/dashboard`. All return JSON. All are GET except `POST /dashboard/analysis` and the two reviews: `PATCH /dashboard/migration/{id}/review` (`{"action": "approve" | "reject", "reviewer_name": "..."}`) and `PATCH /dashboard/dlq/{id}/resolve`.

---

### `GET /dashboard/health`

Checks FastAPI is alive and PostgreSQL is reachable.

**Response:**
```json
{
  "api": "ok",
  "database": "ok",
  "checked_at": "2026-09-22T10:00:00Z"
}
```

Database check: execute `SELECT 1` against `etl_db`. If it fails — `"database": "error"` with an `"error"` field containing the message. Never raise a 500 — always return 200 with status fields.

---

### `GET /dashboard/stats`

Quick stats for the Overview page.

**Response:**
```json
{
  "total_tables": 5,
  "total_migrations": 18,
  "pending_review_count": 2,
  "dlq_count": 1,
  "vector_memory_count": 42,
  "semantic_graph_entries": 6,
  "stale_column_candidates": 4
}
```

Query `etl_db` for all values. `total_tables` = count of user tables in `public` schema excluding system tables. `pending_review_count` = `schema_migration_log` entries with `status = 'PENDING_REVIEW'`.

---

### `GET /dashboard/databases`

Lists available PostgreSQL databases to show in the dropdown.

**Response:**
```json
{
  "databases": ["etl_db", "etl_test", "dashboard_db"]
}
```

Query: `SELECT datname FROM pg_database WHERE datistemplate = false ORDER BY datname`.
Connect via the existing pool DSN — only the database name changes per query.

---

### `GET /dashboard/databases/{db}/tables`

Lists user tables in the selected database.

**Response:**
```json
{
  "database": "etl_db",
  "tables": ["customers", "events", "invoices", "orders", "subscriptions", "tenants", "users"]
}
```

Query `information_schema.tables` where `table_schema = 'public'` and `table_type = 'BASE TABLE'`. Exclude system tables: `schema_migration_log`, `dlq_ingestion_failures`, `column_presence_log`, `vector_drift_memory`, `vector_semantic_graph`, `analysis_sessions`, `ingestion_jobs`, `ingestion_job_writes`.

---

### `GET /dashboard/databases/{db}/tables/{table}/schema`

Column definitions for the selected table.

**Response:**
```json
{
  "database": "etl_db",
  "table": "tenants",
  "columns": [
    {
      "name": "id",
      "type": "bigint",
      "nullable": false,
      "default": "nextval('tenants_id_seq'::regclass)"
    },
    {
      "name": "company_name",
      "type": "character varying(255)",
      "nullable": false,
      "default": null
    }
  ],
  "row_count": 5
}
```

Query `information_schema.columns` ordered by `ordinal_position`. `row_count` from `SELECT COUNT(*) FROM {table}`.

---

### `GET /dashboard/databases/{db}/tables/{table}/sample`

Two sample rows from the selected table.

**Response:**
```json
{
  "database": "etl_db",
  "table": "tenants",
  "rows": [
    {"id": 1, "company_name": "Stackline Analytics", "domain": "stacklineanalytics.example"},
    {"id": 2, "company_name": "Loopkit", "domain": "loopkit.example"}
  ]
}
```

Query: `SELECT * FROM {table} LIMIT 2`. Serialize all values as JSON-safe types — cast timestamps to ISO strings, decimals to strings to avoid precision loss.

**Security:** Table name must be validated against the list returned by `/dashboard/databases/{db}/tables` before being used in the query. Never interpolate `{table}` directly into SQL without validation. Use an allowlist check.

---

### `GET /dashboard/databases/{db}/tables/{table}/history`

Migration history for the selected table from `schema_migration_log`.

**Response:**
```json
{
  "database": "etl_db",
  "table": "tenants",
  "history": [
    {
      "id": 1,
      "applied_at": "2026-09-22T10:00:00Z",
      "ddl_statement": "ALTER TABLE tenants ADD COLUMN stripe_customer_id TEXT",
      "drift_type": "ADDITIVE_SCALAR",
      "llm_generated": false,
      "semantic_note": null,
      "status": "APPLIED",
      "reviewed_by": null
    }
  ]
}
```

Query `schema_migration_log` where `table_name = {table}` ordered by `applied_at DESC`.
Note: `schema_migration_log` lives in `etl_db` regardless of which database is selected in the UI. Always query `etl_db.schema_migration_log` for history.

---

### `POST /dashboard/analysis`

Triggers a Gemini analysis call, persists the result to `dashboard_db.analysis_sessions`, returns the full result.

**Request body:**
```json
{
  "databases_in_context": ["etl_db"],
  "tables_in_context": ["tenants", "users", "subscriptions", "events", "invoices"]
}
```

**Response:**
```json
{
  "id": 1,
  "triggered_at": "2026-09-22T10:30:00Z",
  "databases_in_context": ["etl_db"],
  "tables_in_context": ["tenants", "users", "subscriptions"],
  "summary": "3 schema migrations applied, 1 type conflict pending review",
  "full_response": "... full Gemini analysis text ...",
  "input_context": {...}
}
```

See [Gemini Analysis Contract](#gemini-analysis-contract) for full implementation details.

---

### `GET /dashboard/analysis/history`

List of past analysis sessions — summary view only.

**Response:**
```json
{
  "analyses": [
    {
      "id": 1,
      "triggered_at": "2026-09-22T10:30:00Z",
      "databases_in_context": ["etl_db"],
      "tables_in_context": ["tenants", "users"],
      "summary": "3 schema migrations applied, 1 type conflict pending review"
    }
  ]
}
```

Query `dashboard_db.analysis_sessions` ordered by `triggered_at DESC`. Return all fields except `full_response` and `input_context` — those are heavy and only needed on expand.

---

### `GET /dashboard/analysis/{id}`

Full analysis result for a single session.

**Response:** Full `analysis_sessions` row including `full_response` and `input_context`.

---

## Frontend Architecture

### Routing (`App.tsx`)

React Router v6. Four routes matching sidebar items:

```
/           → Overview
/explorer   → Database Explorer & History
/tester     → Payload Tester
/analysis   → Analysis
```

Sidebar is persistent across all routes. Active route highlighted in sidebar.

### API Client (`src/api/client.ts`)

Single Axios instance:

```typescript
const BASE_URL = 'http://localhost:8000/dashboard'
```

All API calls go through this client. No hardcoded URLs anywhere else in the codebase. Export typed functions for each endpoint — no raw `axios.get` calls in page components.

### State Management

TanStack Query for all server state — no Redux, no Zustand, no Context for API data. Local component state (`useState`) for UI state only (selected database, selected table, active tab).

### Types (`src/types/index.ts`)

All shared TypeScript interfaces defined here. Page components and API client import from this file. No inline type definitions in component files.

Key types:

```typescript
interface HealthStatus {
  api: 'ok' | 'error'
  database: 'ok' | 'error'
  checked_at: string
  error?: string
}

interface Stats {
  total_tables: number
  total_migrations: number
  pending_review_count: number
  dlq_count: number
  vector_memory_count: number
  semantic_graph_entries: number
  stale_column_candidates: number
}

interface Column {
  name: string
  type: string
  nullable: boolean
  default: string | null
}

interface TableSchema {
  database: string
  table: string
  columns: Column[]
  row_count: number
}

interface MigrationEntry {
  id: number
  applied_at: string
  ddl_statement: string
  drift_type: string
  llm_generated: boolean
  semantic_note: string | null
  status: string
  reviewed_by: string | null
}

interface AnalysisSummary {
  id: number
  triggered_at: string
  databases_in_context: string[]
  tables_in_context: string[]
  summary: string
}

interface AnalysisFull extends AnalysisSummary {
  full_response: string
  input_context: Record<string, unknown>
}
```

---

## Page Specifications

### Overview Page

**Route:** `/`

**Sections:**

**Health Panel (top):**
- Shows `api` and `database` status from `GET /dashboard/health` as two coloured badges — green for ok, red for error
- "Last checked: X seconds ago" timestamp
- Refresh button — re-fetches on click, not on interval
- Data is NOT auto-fetched on interval — only on page load and manual refresh

**Stats Panel (below health):**
- 7 stat cards in a grid: Total Tables, Total Migrations, Pending Review, DLQ Records, Vector Memory Entries, Semantic Graph Entries, Stale Column Candidates
- Each card: number + label. Pending Review and DLQ Records use amber/red colouring if non-zero
- Data fetched on page load. Refresh button re-fetches all stats

**Active Databases (below stats):**
- Dropdown populated from `GET /dashboard/databases`
- Selecting a database navigates to `/explorer` with that database pre-selected
- Label: "Jump to database →"

---

### Database Explorer & History Page

**Route:** `/explorer`

**Layout:** Two-column. Left column: database + table selector. Right column: tabbed content.

**Left column — selectors:**
- Database dropdown: populated from `GET /dashboard/databases`
- Table list: populated from `GET /dashboard/databases/{db}/tables` when database selected
- Clicking a table loads content in the right column

**Right column — two tabs:**

**Tab 1 — Schema:**
- Table name as heading with row count shown inline: `tenants (5 rows)`
- Column table: Name | Type | Nullable | Default — one row per column
- Below columns: "Sample Data" section showing 2 rows from `GET /dashboard/databases/{db}/tables/{table}/sample`
- Sample data rendered as a simple HTML table with column names as headers
- If sample fetch fails (empty table) — show "No data yet"

**Tab 2 — Migration History:**
- Timeline list, newest first
- Each entry:
  - Timestamp (formatted as relative: "2 hours ago" + absolute on hover)
  - Drift type badge: colour-coded — ADDITIVE_SCALAR green, TYPE_WIDENING blue, LLM_GENERATED purple, JSONB_FALLBACK teal, PENDING_REVIEW amber
  - LLM badge if `llm_generated = true`
  - Raw DDL statement in a monospace code block
  - Semantic note if non-null — shown in smaller text below DDL
  - Status badge — APPLIED green, PENDING_REVIEW amber, ROLLED_BACK red
- If no history for selected table — show "No migrations recorded for this table"

---

### Payload Tester Page

**Route:** `/tester`

**Layout:** Two panels side by side. Left: input. Right: result.

**Left panel — Payload Input:**

Two input methods — toggle between them:

**Method A — File select / drag and drop:**
- Drag and drop zone or click to browse
- Accepts `.json` files only
- On file load: parse JSON, show formatted preview in a read-only code block
- Validate that parsed JSON has `table` (string) and `payload` (object) keys — show inline error if not

**Method B — Manual text input:**
- Textarea with placeholder showing the expected shape:
  ```json
  {
    "table": "your_table_name",
    "payload": { ... }
  }
  ```
- Parse on submit — show inline error if invalid JSON or missing keys

**Send button:** "Send to Ingest API" — disabled until valid JSON is loaded. Shows spinner while request is in flight.

**Right panel — Result:**

Shown after a successful or failed send:

**Response section:**
- `terminal_status` as a large badge — SUCCESS green, DLQ red, PENDING_REVIEW amber
- `terminal_reason` if non-null — shown below badge
- Raw response JSON in a collapsible code block (collapsed by default)

**Schema Diff section** (shown only if `terminal_status = SUCCESS` and migrations occurred):
- Heading: "Schema Changes Applied"
- Fetches `GET /dashboard/databases/{db}/tables/{table}/history` immediately after a successful ingest — compares the most recent entry timestamp against the time the payload was sent
- Shows each new DDL statement applied during this ingest as a monospace code block with a green `+` prefix
- If no schema change (NO_DRIFT path) — show "No schema changes — direct insert"

**Error section** (shown if terminal_status = DLQ):
- `failure_reason` label
- `pg_error_message` if present in response
- Note: "Payload saved to dead-letter queue"

---

### Analysis Page

**Route:** `/analysis`

**Layout:** Top section — trigger panel. Bottom section — history list.

**Trigger Panel:**

- Heading: "Run Analysis"
- Two multi-select dropdowns:
  - "Databases in context" — populated from `GET /dashboard/databases`
  - "Tables in context" — populated from `GET /dashboard/databases/{db}/tables` for selected databases (union of tables across all selected databases)
- "Run Analysis" button — disabled until at least one database is selected
- Shows spinner while Gemini call is in flight (may take 5–15 seconds)
- On completion: new result appears at top of history list and expands automatically

**History List:**

- Each past analysis shown as a card:
  - Triggered at (relative + absolute on hover)
  - Databases in context as tags
  - Tables in context count: "5 tables"
  - Summary line (one sentence from Gemini)
  - "Expand" button — fetches `GET /dashboard/analysis/{id}` and shows full response inline
  - Full response rendered as formatted text (not a code block — Gemini returns prose)
- Empty state: "No analyses run yet. Select databases above and click Run Analysis."
- History loaded from `GET /dashboard/analysis/history` on page load
- No auto-refresh — history updates only after a new analysis completes

---

## Gemini Analysis Contract

**Endpoint:** `POST /dashboard/analysis`

**Implementation in `app/routers/dashboard.py`:**

**Step 1 — Gather context from `etl_db`:**

```python
context = {
    "schema_migration_log": [
        # All rows ordered by applied_at
        # Fields: table_name, ddl_statement, drift_type, llm_generated,
        #         semantic_note, status, reviewed_by, applied_at
    ],
    "dlq_ingestion_failures": [
        # All rows
        # Fields: target_table, failure_reason, pg_error_message,
        #         retry_count, resolved, failed_at
    ],
    "vector_semantic_graph": [
        # All rows
        # Fields: source_table, source_column, related_table,
        #         related_column, relationship_type, confidence
    ],
    "stale_columns": [
        # column_presence_log entries where status = STALE_COLUMN_CANDIDATE
        # Fields: table_name, column_name, last_seen_at, status
    ]
}
```

Filter by `tables_in_context` from the request — only include rows relevant to the selected tables. If a table is not in `tables_in_context`, exclude its entries.

**Step 2 — Build prompt:**

```
You are a database analyst reviewing an autonomous schema drift and ETL migration system.
The system automatically detects JSON payload structure changes and applies DDL migrations
to a PostgreSQL database. It uses an LLM for complex cases and routes failures to a
dead-letter queue.

Below is the current state of the system for the following tables: {tables_in_context}

SCHEMA MIGRATION LOG:
{schema_migration_log as formatted JSON}

DEAD-LETTER QUEUE:
{dlq_ingestion_failures as formatted JSON}

SEMANTIC RELATIONSHIP GRAPH:
{vector_semantic_graph as formatted JSON}

STALE COLUMN CANDIDATES:
{stale_columns as formatted JSON}

Provide a structured analysis covering:
1. WHAT WAS DONE — summarise all schema changes applied, grouped by table
2. HOW IT WAS CARRIED OUT — rule-based vs LLM-generated, type widenings vs additions
3. WHAT WENT WRONG — DLQ records, PENDING_REVIEW items, any patterns in failures
4. RELATIONSHIP INSIGHTS — what the semantic graph reveals about table relationships
5. SUGGESTIONS — specific actionable recommendations for schema design, pending reviews,
   stale columns, and any data quality concerns

Be concise and specific. Reference actual table and column names from the data provided.
Start your response with a one-sentence summary on a line by itself, then a blank line,
then the full analysis.
```

**Step 3 — Call Gemini:**

```python
import google.generativeai as genai

model = genai.GenerativeModel("gemini-3.5-flash")
response = model.generate_content(prompt)
full_text = response.text
```

**Step 4 — Extract summary:**

First line of `full_text` (before the first blank line) is the summary. Store separately.

**Step 5 — Persist to `dashboard_db`:**

Insert into `analysis_sessions`:
- `triggered_at`: now
- `databases_in_context`: from request
- `tables_in_context`: from request
- `summary`: extracted first line
- `full_response`: full `full_text`
- `input_context`: the `context` dict as JSONB

**Step 6 — Return** the full inserted row.

**Token limit awareness:** If the assembled context exceeds ~6000 tokens, truncate `schema_migration_log` to the 50 most recent entries and `dlq_ingestion_failures` to the 20 most recent. Log a warning when truncation occurs.

---

## CORS Configuration

Add to `app/main.py` immediately after `app = FastAPI(...)`:

```python
from fastapi.middleware.cors import CORSMiddleware

app.add_middleware(
    CORSMiddleware,
    allow_origins=["http://localhost:9999"],
    allow_credentials=True,
    allow_methods=["GET", "POST", "PATCH"],
    allow_headers=["*"],
)
```

Vite config (`dashboard/vite.config.ts`) — set dev server port:

```typescript
import { defineConfig } from 'vite'
import react from '@vitejs/plugin-react'

export default defineConfig({
  plugins: [react()],
  server: {
    port: 9999
  }
})
```

---

## What Agents Must Never Do

- **Never add a new Docker container for the dashboard** — frontend runs on localhost directly
- **Never interpolate table or database names directly into SQL** — always validate against allowlist first
- **Never add a new Python package** without checking if it already exists in `requirements.txt`
- **Never modify `app/main.py` beyond the two specified additions** (CORS middleware + router include)
- **Never add auto-refresh polling** to any component — all data fetching is on-demand or on page load only
- **Never store API keys in frontend code** — Gemini key stays in `.env`, accessed only by FastAPI
- **Never add scheduling or background tasks** to the analysis endpoint
- **Never create tables in `etl_db` for dashboard purposes** — dashboard data goes to `dashboard_db` only
- **Never use Redux, Zustand, or Context API for server state** — TanStack Query only
- **Never add inline type definitions in component files** — all types in `src/types/index.ts`

---

## Testing Expectations

No automated test suite required for the dashboard. Manual verification checklist after build:

**Backend endpoints — verify with curl before starting frontend:**

```bash
curl -s http://localhost:8000/dashboard/health | python3 -m json.tool
curl -s http://localhost:8000/dashboard/stats | python3 -m json.tool
curl -s http://localhost:8000/dashboard/databases | python3 -m json.tool
curl -s "http://localhost:8000/dashboard/databases/etl_db/tables" | python3 -m json.tool
curl -s "http://localhost:8000/dashboard/databases/etl_db/tables/tenants/schema" | python3 -m json.tool
curl -s "http://localhost:8000/dashboard/databases/etl_db/tables/tenants/sample" | python3 -m json.tool
curl -s "http://localhost:8000/dashboard/databases/etl_db/tables/tenants/history" | python3 -m json.tool
curl -s http://localhost:8000/dashboard/analysis/history | python3 -m json.tool
```

**Frontend — manual checklist:**

- [ ] `npm run dev` starts on port 9999 without errors
- [ ] Overview page loads with health badges and stat cards
- [ ] Refresh button on Overview re-fetches health and stats
- [ ] Database dropdown on Overview navigates to Explorer with correct database pre-selected
- [ ] Explorer: selecting a database populates table list
- [ ] Explorer: selecting a table shows schema tab with columns and sample rows
- [ ] Explorer: History tab shows migration entries with correct drift type badges
- [ ] Payload Tester: drag and drop a valid JSON file, preview appears
- [ ] Payload Tester: Send button fires POST /ingest/sync, result panel appears
- [ ] Payload Tester: schema diff appears when migrations occurred
- [ ] Analysis: Run Analysis button disabled until database selected
- [ ] Analysis: Gemini call completes, result appears at top of history
- [ ] Analysis: Expand button on history card loads full response
- [ ] No console errors on any page

---

## Development Plan & Task Breakdown

### Phase 1 — Backend (FastAPI additions)
- [ ] 1.1 `scripts/bootstrap_dashboard_db.sql` — table definition and index
- [ ] 1.2 `app/routers/dashboard.py` — skeleton with all 10 endpoint stubs returning empty responses
- [ ] 1.3 `app/main.py` — CORS middleware + router include (two lines only)
- [ ] 1.4 Implement `GET /dashboard/health`
- [ ] 1.5 Implement `GET /dashboard/stats`
- [ ] 1.6 Implement `GET /dashboard/databases`
- [ ] 1.7 Implement `GET /dashboard/databases/{db}/tables`
- [ ] 1.8 Implement `GET /dashboard/databases/{db}/tables/{table}/schema`
- [ ] 1.9 Implement `GET /dashboard/databases/{db}/tables/{table}/sample` — with table name allowlist validation
- [ ] 1.10 Implement `GET /dashboard/databases/{db}/tables/{table}/history`
- [ ] 1.11 Implement `POST /dashboard/analysis` — context gathering + Gemini call + persist + return
- [ ] 1.12 Implement `GET /dashboard/analysis/history`
- [ ] 1.13 Implement `GET /dashboard/analysis/{id}`
- [ ] 1.14 Verify all endpoints with curl checklist above

### Phase 2 — Frontend scaffold
- [ ] 2.1 `dashboard/` — Vite + React + TypeScript + Tailwind scaffold (`npm create vite@latest`)
- [ ] 2.2 Install dependencies: `react-router-dom`, `@tanstack/react-query`, `axios`
- [ ] 2.3 `vite.config.ts` — port 9999
- [ ] 2.4 Tailwind config and PostCSS setup
- [ ] 2.5 `src/types/index.ts` — all shared TypeScript types
- [ ] 2.6 `src/api/client.ts` — Axios instance + typed functions for all 10 endpoints
- [ ] 2.7 `App.tsx` — React Router layout with sidebar + 4 routes
- [ ] 2.8 `components/Sidebar.tsx` — 4 nav items, active route highlighting

### Phase 3 — Overview page
- [ ] 3.1 `components/StatCard.tsx`
- [ ] 3.2 `components/RefreshButton.tsx`
- [ ] 3.3 `pages/Overview.tsx` — health panel + stats grid + database jump dropdown

### Phase 4 — Database Explorer & History page
- [ ] 4.1 `components/DatabaseDropdown.tsx`
- [ ] 4.2 `components/TableSelector.tsx`
- [ ] 4.3 `components/SchemaView.tsx` — column table
- [ ] 4.4 `components/SampleDataView.tsx` — 2-row sample table
- [ ] 4.5 `components/MigrationTimeline.tsx` — history list with drift type badges
- [ ] 4.6 `pages/ExplorerHistory.tsx` — two-column layout, two tabs, wires components

### Phase 5 — Payload Tester page
- [ ] 5.1 `components/DiffView.tsx` — schema diff display after successful ingest
- [ ] 5.2 `pages/PayloadTester.tsx` — file input + drag and drop + send button + result panel

### Phase 6 — Analysis page
- [ ] 6.1 `components/AnalysisCard.tsx` — single analysis history card with expand
- [ ] 6.2 `components/AnalysisHistory.tsx` — list of analysis cards
- [ ] 6.3 `pages/Analysis.tsx` — trigger panel + history list

### Phase 7 — Integration & manual verification
- [ ] 7.1 Run curl checklist against all backend endpoints
- [ ] 7.2 Run frontend manual checklist
- [ ] 7.3 Test full flow: send payload via Payload Tester → check Explorer shows new column → run Analysis → verify Analysis history persists after page refresh

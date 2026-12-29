# DriftEngine CLI — Design Specification

> **Type:** Design specification, kept in line with the CLI as built (2026-12-29)
> **Date:** 2026-11-03
> **Scope:** Mode 1 — one-shot commands + TUI watch. No interactive REPL.
> **Output:** `docs/extended-features/cli-spec.md`

---

## Table of Contents

1. [Context and Rationale](#1-context-and-rationale)
2. [Design Inspirations](#2-design-inspirations)
3. [Technical Foundation](#3-technical-foundation)
4. [Command Surface](#4-command-surface)
5. [TUI Watch Panel Specification](#5-tui-watch-panel-specification)
6. [Output Format Conventions](#6-output-format-conventions)
7. [Connection and Configuration](#7-connection-and-configuration)
8. [Entry Point and Packaging](#8-entry-point-and-packaging)
9. [File Layout](#9-file-layout)
10. [Phased Implementation Roadmap](#10-phased-implementation-roadmap)
11. [Dependency List](#11-dependency-list)

---

## 1. Context and Rationale

DriftEngine is infrastructure — a schema drift bridge between a JSON payload source and
a PostgreSQL database. It has no end users. Its operators are developers and DBAs who
live in the terminal. The dashboard is a visualization layer; the CLI is the operational
layer.

The CLI adds:
- **Scriptability** — every command is pipeable and returns a defined exit code (§6). Works in CI,
  Makefiles, cron jobs, deployment scripts.
- **Speed** — approving 40 pending migrations, draining a DLQ, checking circuit breaker
  states — all from one command without opening a browser.
- **Observability** — `driftengine jobs track <id>` shows a live node-by-node pipeline
  trace in the terminal as a real job executes. Same information as the dashboard
  Pipeline page, no browser required.
- **Composability** — `driftengine dlq list --json | jq '.[] | select(.retry_count > 2)'`

### What the CLI is not

- Not a general PostgreSQL client — operates on DriftEngine's own tables only
- Not a replacement for the dashboard — different affordances for different contexts
- Not a management plane for the FastAPI server — the server manages itself
- Not a REPL (Mode 2) — that is a separate, later scope

---

## 2. Design Inspirations

### Observable autonomy

The guiding principle: **the system acts, you watch in real time**. Progress is shown
while a job runs, not only when it ends. This gives:

1. **Early interruption** — if the operation is going wrong, Ctrl+C within seconds. The
   cost of interruption is far lower than the cost of undoing.
2. **Trust** — a glass-box pipeline that shows its work is more trustworthy than a
   black-box that returns a result after 30 seconds.

`rich.Live` gives a persistent updating region: declare what the panel should look like,
update state, and the library handles the redraw.

**Key principle adopted:** `driftengine ingest --watch` must show each LangGraph node
activating in real time — not a spinner that ends with "SUCCESS". The operator sees
`inspector → active`, `ddl → active`, `validation ✓` as the job progresses.

### pgcli — Operator-Grade Output

pgcli's design principles applied here:

- **Context-aware output** — if results are wider than the terminal, auto-switch to
  vertical format. Never let a table overflow and become unreadable.
- **Syntax highlighting in output** — DDL statements in migration history render with
  SQL highlighting via `rich.Syntax`, not as plain strings.
- **Explicit prompt on destructive operations** — `approve`, `reject`, `resolve` ask
  for confirmation unless `--yes` is passed. Without a terminal they refuse to run
  without `--yes`; they never confirm by themselves.
- **`--json` flag on everything** — every command supports machine-readable output.

---

## 3. Technical Foundation

### Stack

| Library | Version | Role |
|---|---|---|
| `typer` | `0.16.0` | Command definition, argument/option parsing, `--help` generation |
| `click` | `8.1.8` | Pinned: typer 0.16 does not enforce required arguments with click 8.2+ |
| `rich` | `>=13.7` | Tables, panels, syntax highlighting, `Live` for TUI watch |
| `python-dotenv` | `>=1.0` | `.env` loading in CLI context |
| `httpx` | `<0.28` | Already installed — HTTP for `ingest` and review/resolve |
| `psycopg[binary,pool]` | `3.2.3` | Already installed — direct DB queries |
| `pydantic-settings` | `2.5.2` | Already installed — `settings` singleton reuse |
| `asyncio` | stdlib | Async DB calls wrapped from sync typer commands |

**No new heavy dependencies.** `typer` + `rich` + `python-dotenv` together are under
4 MB. Everything else is already in `requirements.txt`.

### Architecture: Direct Import

The CLI imports `app.*` directly — it does not call the FastAPI server over HTTP,
with two exceptions:

1. **`driftengine ingest`** — calls the API, which checks the payload and queues it for
   the worker. Both processes must be running.
2. **`driftengine migrations approve/reject`** and **`driftengine dlq resolve`** — call
   the dashboard review endpoints via HTTP, so that a type change is checked and run in
   one place. The API must be running; the worker need not be.

All read commands (schema, jobs list, stats, etc.) use direct DB import — no HTTP,
no FastAPI server required.

**What direct import requires:**
- CLI must run from the project root (where `.env` lives), OR `POSTGRES_DSN` set in env
- A separate lightweight CLI pool (min=1, max=3) — not the app pool (min=2, max=10)
- The LangGraph compiled graph is never imported by CLI commands (except indirectly
  via the HTTP call)

### Async strategy

All DB calls use psycopg3 async interface. Typer commands are sync. Pattern:

```python
def _run(coro):
    return asyncio.run(coro)

@app.command()
def schema_show(table: str):
    _run(_schema_show_impl(table))
```

`asyncio.run()` in a sync wrapper — no `anyio`, no `asyncer`.

---

## 4. Command Surface

### Entry point

```
driftengine [OPTIONS] COMMAND [ARGS]
```

### Command groups

```
driftengine ingest      Send a payload through the pipeline
driftengine jobs        Inspect and track async jobs
driftengine schema      Inspect table schemas and migration history
driftengine migrations  Review pending migrations (approve / reject)
driftengine dlq         Inspect and resolve DLQ entries
driftengine system      Health, stats, circuit breakers, queue depth
```

Short aliases (hidden from `--help`, registered as additional commands):
```
driftengine i     → ingest
driftengine j     → jobs
driftengine s     → schema
driftengine sys   → system
```

---

### 4.1 `driftengine ingest`

```
driftengine ingest send <file_or_stdin> [--table <table>] [--watch [--timeout <s>]] [--json] [--quiet]
```

**Arguments and options:**
- Positional: path to `.json` file, or `-` for stdin
- `--table` / `-t` — target table (required if not in the JSON body as `"table"` key)
- `--watch` / `-w` — show live TUI pipeline panel while job executes
- `--json` — output result as JSON
- `--timeout` — only with `--watch`: stop watching after this many seconds. The job keeps
  running; exit code 1
- `--yes` / `-y` — accepted, but `send` never asks anything

**Flow:**
1. Read and validate JSON from file or stdin
2. Resolve table from `--table` flag or JSON `"table"` key
3. Without `--watch`: `POST /ingest/sync`, then a one-line result
4. With `--watch`: `POST /ingest`, then the live TUI panel (§5)

**Format.** The CLI always sends the `flat_json` shape, `{"table": ..., "payload": {...}}`,
without an `X-Source-ID`; it cannot send `nested_json` or `key_value`. The API ignores extra
top-level keys in `flat_json`, so the CLI refuses a file that has any. The JSON text is sent
as it was read: a number that cannot be stored exactly is refused by the API with 422.

**Output without `--watch`:**
```
  ✓  SUCCESS   orders   5.1s   (job: a3f9bc12)
  ✗  DLQ       orders   8.2s   TYPE_CONFLICT on column amount
```

**`--json` output:**
```json
{
  "job_id": "a3f9bc12",
  "table": "orders",
  "terminal_status": "SUCCESS",
  "terminal_reason": null,
  "duration_s": 5.1
}
```

**Exit codes:** 0 = SUCCESS, 1 = DLQ or an error, 2 = wrong usage (see §6)

---

### 4.2 `driftengine jobs`

#### `driftengine jobs list`

```
driftengine jobs list [--status <status>] [--limit <n>] [--json]
```

- `--status`: ALL (default) / PENDING / RUNNING / SUCCESS / FAILED / CRASHED
- `--limit`: default 20

Output:
```
  ID            Source   Table    Status    Duration   Age
  ────────────────────────────────────────────────────────
  a3f9bc12…    src_a    orders   SUCCESS   5.1s       2m ago
  b7e21d09…    src_b    users    RUNNING   —          5s ago
  c4f83a11…    src_a    orders   FAILED    8.2s       1h ago
```

If `ingestion_jobs` table not yet created: shows `[dim]Job queue not available —
ingestion_jobs table not yet created.[/dim]` and exits 0.

#### `driftengine jobs inspect <job_id>`

```
driftengine jobs inspect <job_id> [--json]
```

Full record in a `rich.Panel`: id, source_id, target_table, status, terminal_status,
terminal_reason, enqueued_at, started_at, completed_at, worker_id, result (collapsible).

#### `driftengine jobs track <job_id>`

```
driftengine jobs track <job_id> [--timeout <s>] [--json]
```

Live TUI pipeline panel (§5). Polls until terminal state; exit 0 only for SUCCESS.
`--timeout` stops watching after that many seconds (exit 1), Ctrl+C at once (exit 130);
neither stops the job.

---

### 4.3 `driftengine schema`

#### `driftengine schema show <table>`

```
driftengine schema show <table> [--json]
```

Queries `information_schema.columns` directly.

```
  Table: orders   (1,203 rows)

  Column           Type              Nullable   Default
  ──────────────────────────────────────────────────────
  id               BIGSERIAL         NO         —
  customer_id      BIGINT            YES        —
  amount           NUMERIC(18,4)     YES        —
  shipped_at       TIMESTAMPTZ       YES        —
  ingested_at      TIMESTAMPTZ       NO         now()
```

#### `driftengine schema history <table>`

```
driftengine schema history <table> [--limit <n>] [--json]
```

Queries `schema_migration_log`. DDL rendered with `rich.Syntax` (SQL highlighting).

```
  Migration history: orders   (4 entries)

  #42   2m ago    ADDITIVE_SCALAR   APPLIED
  ALTER TABLE orders ADD COLUMN shipped_at TIMESTAMPTZ

  #38   1h ago    TYPE_WIDENING     APPLIED
  ALTER TABLE orders ALTER COLUMN customer_id TYPE BIGINT

  #31   3h ago    LLM_GENERATED     PENDING_REVIEW
  ALTER TABLE orders ALTER COLUMN amount TYPE TEXT
```

#### `driftengine schema stale`

```
driftengine schema stale [--table <table>] [--json]
```

Lists `STALE_COLUMN_CANDIDATE` entries from `column_presence_log`.

---

### 4.4 `driftengine migrations`

#### `driftengine migrations list`

```
driftengine migrations list [--status <status>] [--json]
```

Default filter: `PENDING_REVIEW`. Queries `schema_migration_log`.

#### `driftengine migrations approve <id>`

```
driftengine migrations approve <id> --reviewer <name> [--yes]
```

Shows the DDL and asks for confirmation (unless `--yes`), then calls
`PATCH /dashboard/migration/{id}/review` with `action: approve`. **Approving runs the type
change.** The API checks it against the live schema first and answers 409 if it would lose a
stored value or no longer fits; the row then stays pending. Dead-lettered payloads are not
sent again.

Without a terminal, or with `--json`, `--yes` and `--reviewer` are required; otherwise the
command exits 1 and sends nothing.

```
  Pending migration #42 on orders:
  ALTER TABLE orders ALTER COLUMN amount TYPE TEXT

  Approve? [y/N]: y
  ✓ Migration #42 approved by alice
```

#### `driftengine migrations reject <id>`

Same as approve with `action: reject`. It runs nothing, and the column gets no further
proposals.

---

### 4.5 `driftengine dlq`

#### `driftengine dlq list`

```
driftengine dlq list [--table <table>] [--all] [--json]
```

Default: unresolved only. `--all` shows resolved too.

```
  DLQ entries   (3 unresolved)

  ID   Table     Reason                Retries   Age
  ────────────────────────────────────────────────────
  71   orders    TYPE_CONFLICT         3         5m
  68   users     MAX_RETRIES_EXCEEDED  3         1h
  55   tenants   SHADOW_COLUMN_EXISTS  0         3h
```

#### `driftengine dlq inspect <id>`

```
driftengine dlq inspect <id> [--json]
```

Full record. `last_attempted_sql` syntax-highlighted. Traceback truncated to 3 lines
with `(N more lines)` note.

#### `driftengine dlq resolve <id>`

```
driftengine dlq resolve <id> --reviewer <name> [--yes]
```

Confirms (same rules as `approve`), then calls `PATCH /dashboard/dlq/{id}/resolve`. It only
marks the entry; the payload is not sent again. The reviewer name is not stored.

---

### 4.6 `driftengine system`

#### `driftengine system health`

```
driftengine system health [--json]
```

```
  System Health

  API          ● ok
  Database     ● ok          (pool: 1/3 connections active)
  Redis        ● ok          (ping: 1ms)
  Queue depth  3 jobs

  Circuit breakers:
    groq             CLOSED
    gemini_llm       CLOSED
    gemini_embedding CLOSED
```

Redis / circuit breaker rows show `– not configured` if Redis unavailable.
Never errors on missing optional components.

#### `driftengine system stats`

```
driftengine system stats [--json]
```

```
  System Statistics

  User tables           12
  Total migrations     148
  Pending review         2   ← amber
  DLQ records            3   ← red
  Vector memory        891
  Semantic graph        44
  Stale columns          7   ← amber
```

#### `driftengine system circuit-breakers`

```
driftengine system circuit-breakers [--json]
```

Queries Redis `circuit:{provider}:state` keys for `groq`, `gemini_llm`,
`gemini_embedding`. Shows "not configured" if Redis absent.

```
  Circuit Breakers

  Provider          State       Failures   Window
  ──────────────────────────────────────────────────
  groq              CLOSED      0          60s
  gemini_llm        OPEN        5          60s    ← red
  gemini_embedding  HALF_OPEN   1          60s    ← amber
```

---

## 5. TUI Watch Panel Specification

Activated by `driftengine ingest --watch` or `driftengine jobs track <id>`.
Implemented with `rich.Live`.

### Layout

```
┌─────────────────────────────────────────────────────────────┐
│  HEADER (2 rows, fixed)                                     │
│  DriftEngine Pipeline  │  job: a3f9bc12  │  table: orders   │
│  source: src_a         │  elapsed: 5.1s  │  status: RUNNING │
├─────────────────────────────────────────────────────────────┤
│  PIPELINE TABLE                                             │
│                                                             │
│  Layer    Node                Status     Duration  Detail   │
│  ───────────────────────────────────────────────────────    │
│  Gateway  connectivity_guard  ✓ done     0.1s      db ok    │
│  Graph    inspector           ✓ done     2.3s      1 drift  │
│  Graph    semantic            ✓ done     1.8s      L1+RAG   │
│  Graph    ddl                 ● active   …         —        │
│  Graph    validation          ○ pending  —         —        │
│  Graph    execution           ○ pending  —         —        │
│  Graph    healing             ○ pending  —         —        │
│  Graph    memory              ○ pending  —         —        │
│                                                             │
└─────────────────────────────────────────────────────────────┘
```

Only the 8 LangGraph graph nodes are shown. The ingestion, gateway, and queue layers
complete before the CLI can observe job state — they are not shown.

### Status symbols

| Symbol | Color | Meaning |
|---|---|---|
| `○` | dim white | Pending — not yet reached |
| `●` | blue bold | Active — currently executing |
| `✓` | green | Done — completed successfully |
| `✗` | red | Error — node produced a failure |
| `–` | dim | Skipped — not on this execution path |

### Detail column per node

| Node | Detail shown |
|---|---|
| `connectivity_guard` | `db ok` or `db unreachable` |
| `inspector` | `{n} drift items` or `no drift` |
| `semantic` | `L1:{n} RAG:{n}` |
| `ddl` | `{n} proposals  llm:yes/no` |
| `validation` | `passed` or `failed: {stage}` |
| `execution` | `DDL+INSERT ok` or `INSERT failed` |
| `healing` | `attempt {n}/{max}` |
| `memory` | `written` or `skipped` |

### Terminal state

| `terminal_status` | Header color | Final line |
|---|---|---|
| `SUCCESS` | green | `✓ Complete in {duration}s` |
| `DLQ` | red | `✗ Dead-letter queue — {reason}` |
| `DB_UNAVAILABLE` | bright red | `✗ DB unreachable — job re-queued` |

After the terminal state the last panel stays on screen and the command exits.

### Polling strategy

Poll every 1.5 s. Data source fallback chain:
1. `GET /jobs/{job_id}` from FastAPI (if available)
2. Direct query of `ingestion_jobs` table via CLI pool
3. Static result from synchronous ingest response (no polling needed)

---

## 6. Output Format Conventions

### Colors

| Meaning | Rich markup | Usage |
|---|---|---|
| Success / ok | `[green]` / `[bold green]` | SUCCESS, health ok, approved |
| Active / running | `[bold blue]` | RUNNING, active node |
| Warning / review | `[yellow]` / `[bold yellow]` | PENDING_REVIEW, stale, amber counts |
| Error / failure | `[red]` / `[bold red]` | DLQ, FAILED, CRASHED, circuit OPEN |
| Pending / skipped | `[dim]` | Not-yet-reached nodes, unconfigured features |
| Identifiers | `[cyan]` | Table names, job IDs, column names |
| DDL statements | `rich.Syntax` | SQL lexer, monokai theme |
| Timestamps | `[dim]` | Age strings, ISO datetimes |

### `--json` flag

Every command supports `--json`:
- Output is a single JSON object or array to stdout
- No rich formatting, no color
- Exit code still reflects semantic result
- Errors: `{"error": "message"}` to stderr

### `--quiet` flag

Suppresses all output except errors. Exit code still set correctly.
Non-interactive stdin (piped) does not enable `--quiet` automatically.

### Confirmation prompts

`approve`, `reject` and `resolve` always ask unless `--yes` / `-y` is passed. If they cannot
ask, because stdin is not a terminal or `--json` is set, they exit 1 and send nothing.

### Exit codes

| Code | Meaning |
|---|---|
| 0 | Done; for `ingest send` and `jobs track`: the job ended in SUCCESS |
| 1 | The job ended otherwise, `--timeout` ran out, a question was declined or could not be asked, or an error |
| 2 | Wrong usage: a missing argument, an unknown option or command, a value out of range |
| 130 | Ctrl+C |

### Terminal width

All rich tables use auto-width columns. If terminal < 80 columns: switch to
vertical format (one field per line per record) — inspired by pgcli's
`--auto-vertical-output`.

---

## 7. Connection and Configuration

### `.env` loading

The CLI reuses `app/config.py`'s `Settings` singleton which already loads `.env`
via `pydantic-settings`. No separate config file. No `~/.driftengine/` directory.

If `.env` is not in cwd and `POSTGRES_DSN` is not in the environment:

```
  Error: POSTGRES_DSN not set.
  Run from the project root where .env lives, or set POSTGRES_DSN in your shell.
```

### CLI DB pool

Separate from the app pool — `app/cli/db.py` maintains `min_size=1, max_size=3`.
Initialized lazily on first use. Torn down via `atexit`. Never conflicts with a
running FastAPI server (different process, different pool instance).

### Redis (optional)

Attempts connection using `REDIS_URL` from settings (default: `redis://localhost:6380/0`).
If Redis unavailable: affected rows/commands show `– not configured`. Never errors
on missing Redis.

### HTTP calls (ingest + review/resolve)

Targets `http://localhost:8000`. If server not reachable:

```
  Error: FastAPI server not reachable at localhost:8000.
  Start with: uvicorn app.main:app --reload
```

Timeout: 120 s for ingest (LLM calls can be slow), 30 s for review/resolve.

---

## 8. Entry Point and Packaging

### `pyproject.toml`

Created at the project root. Coexists with `requirements.txt` (kept for Docker).

```toml
[build-system]
requires = ["setuptools>=68"]
build-backend = "setuptools.backends.legacy:build"

[project]
name = "driftengine"
version = "0.1.0"
requires-python = ">=3.11"
dependencies = [
    "typer==0.16.0",
    "click==8.1.8",
    "rich>=13.7",
    "python-dotenv>=1.0",
]

[project.scripts]
driftengine = "app.cli.main:app"

[tool.setuptools.packages.find]
where = ["."]
include = ["app*"]
```

### Install

```bash
pip install -e .
driftengine --help
```

### Fallback without install

```bash
python -m app.cli --help
python -m app.cli system health
```

---

## 9. File Layout

```
app/
└── cli/
    ├── __init__.py
    ├── __main__.py          ← python -m app.cli entry point
    ├── main.py              ← typer app + group registration + aliases
    ├── db.py                ← CLI-scoped async pool
    ├── output.py            ← rich console singleton, helpers, color system
    ├── util.py              ← error handling, exit codes, formatting helpers
    ├── writes.py            ← confirmation and the PATCH calls of approve/reject/resolve
    ├── commands/
    │   ├── __init__.py
    │   ├── ingest.py
    │   ├── jobs.py
    │   ├── schema.py
    │   ├── migrations.py
    │   ├── dlq.py
    │   └── system.py
    └── tui/
        ├── __init__.py
        └── watch.py         ← rich.Live pipeline watch panel
```

---

## 10. Phased Implementation Roadmap

All six phases are done. The list is kept as a record of the order.

### Phase 1 — Foundation
`pyproject.toml`, `app/cli/` skeleton, `driftengine --help` works,
`driftengine system health` connects to DB and renders health panel.
New deps: `typer`, `rich`, `python-dotenv`.

### Phase 2 — Read-only commands
`schema show/history/stale`, `jobs list/inspect`, `migrations list`,
`dlq list/inspect`, `system stats/circuit-breakers`.
No new deps. No writes.

### Phase 3 — Ingest (synchronous path)
`driftengine ingest send <file>` via HTTP to `localhost:8000`.
Uses `httpx` (already installed). No `--watch` yet.

### Phase 4 — TUI Watch Panel
`watch.py` + `driftengine ingest --watch` + `driftengine jobs track`.
Uses `rich.Live`. No new deps.

### Phase 5 — Write commands + async job detection
`migrations approve/reject`, `dlq resolve` via HTTP.
Async API detection in `ingest` — switches to polling when `GET /jobs` available.

### Phase 6 — Polish
Short aliases, `--quiet` flag, narrow terminal vertical output, help text pass,
exception guard audit.

---

## 11. Dependency List

| Package | Version | Status | Notes |
|---|---|---|---|
| `typer` | `0.16.0` | **New — required** | CLI framework, `--help` generation |
| `click` | `8.1.8` | **Pinned** | typer 0.16 does not work with click 8.2+ |
| `rich` | `>=13.7` | **New — required** | Tables, panels, syntax, Live TUI |
| `python-dotenv` | `>=1.0` | **New — required** | `.env` loading in CLI context |
| `httpx` | `<0.28` | Already installed | Ingest + review/resolve HTTP calls |
| `psycopg[binary,pool]` | `3.2.3` | Already installed | Direct DB queries |
| `pydantic-settings` | `2.5.2` | Already installed | `settings` singleton |
| `asyncio` | stdlib | Already installed | Async wrapper for typer commands |

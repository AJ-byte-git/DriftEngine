# SETUP.md — Getting Started
## Autonomous Schema Drift & ETL Migration Engine

This guide walks you through starting the full system from a fresh clone:
PostgreSQL and Redis in Docker, the API and the worker on the host, the one-time
database bootstrap, and the React dashboard.

> **What has been run.** Everything here that uses `db` and `redis` in Docker and the API,
> worker, tests and dashboard on the host. The `app` and `worker` images, Prometheus and
> Grafana have **never been run with the current code**: `docker compose up --build` is
> **UNTESTED**, and their part of `docker-compose.yml` is checked by tests only.

---

## Table of Contents

- [Prerequisites](#prerequisites)
- [1. Clone and configure environment](#1-clone-and-configure-environment)
- [2. Start the services](#2-start-the-services)
- [3. Bootstrap the dashboard database](#3-bootstrap-the-dashboard-database)
- [4. Verify the backend API](#4-verify-the-backend-api)
- [5. Start the frontend dashboard](#5-start-the-frontend-dashboard)
- [Stopping the system](#stopping-the-system)
- [Ports reference](#ports-reference)
- [Troubleshooting](#troubleshooting)

---

## Prerequisites

The following must already be installed on your Linux machine:

| Tool | Minimum version | Check |
|---|---|---|
| Docker + Docker Compose plugin | Docker 24+ | `docker --version` |
| Python | 3.12 | `python3.12 --version` |
| Node.js | 18+ | `node --version` |
| npm | 9+ | `npm --version` |

> Docker requires your user to be in the `docker` group, or you need to prefix
> commands with `sudo`. This guide uses `sudo` explicitly to avoid ambiguity.

---

## 1. Clone and configure environment

```bash
git clone <repo-url>
cd DriftEngine
```

Copy the example environment file and fill in your API keys:

```bash
cp .env.example .env
```

Open `.env` and set the following — everything else has sensible defaults:

```
GROQ_API_KEY=your_groq_api_key_here
GEMINI_API_KEY=your_gemini_api_key_here
```

> **Where to get keys:**
> - Groq: https://console.groq.com — free tier, no credit card needed
> - Gemini: https://aistudio.google.com/app/apikey — free tier

Leave `POSTGRES_DSN`, `POSTGRES_USER`, `POSTGRES_PASSWORD`, and `POSTGRES_DB`
at their defaults unless you have a reason to change them.

Both variables must be present; leave one empty to switch that provider off. Without keys
the system still works for scalar fields and safe widenings; nested values and type
conflicts then go to the dead-letter queue. The README lists
[what else needs a key](../../README.md#llm-api-keys).

---

## 2. Start the services

### Databases in Docker, API and worker on the host (the way that is used)

```bash
docker compose -p driftengine up -d db redis
```

Then follow [Local venv](#local-venv-running-the-tests-on-the-host) and
[Running the app and the worker on the host](#running-the-app-and-the-worker-on-the-host).

### The whole stack in Docker (UNTESTED with the current code)

This would start PostgreSQL 16 (with pgvector), Redis 7, the FastAPI backend, the
worker, Prometheus and Grafana as compose project `driftengine`:

```bash
sudo docker compose up --build -d
```

The first run builds the Python image. Wait for all containers to report healthy:

```bash
sudo docker compose ps
```

You should see all six services showing `(healthy)`:

```
NAME                          STATUS
driftengine-app-1             Up X minutes (healthy)
driftengine-worker-1          Up X minutes (healthy)
driftengine-db-1              Up X minutes (healthy)
driftengine-redis-1           Up X minutes (healthy)
driftengine-prometheus-1      Up X minutes (healthy)
driftengine-grafana-1         Up X minutes (healthy)
```

If the `app` container shows `(health: starting)`, wait 15–20 seconds and
check again. It waits for the database and Redis to be ready before starting.

Prometheus (http://localhost:9090) scrapes the API and the worker and has one alert rule,
`DeadLetterWriteFailed` (`infra/prometheus/alerts.yml`). There is no Alertmanager, so the
alert shows only under *Alerts* in the Prometheus UI. Grafana (http://localhost:3001, user
`admin`, password from `GRAFANA_ADMIN_PASSWORD`, default `admin`) has the datasource and
the DriftEngine dashboard provisioned.

### Local venv (running the tests on the host)

Tests run in a project virtualenv on the host, against the compose databases
(Postgres on **5433**, Redis on **6380**) — not inside a container:

```bash
/usr/bin/python3.12 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
pip install -e . --no-deps          # the `driftengine` command

# One-time: the tests use a separate database, etl_test, on the compose Postgres.
sudo docker compose -p driftengine exec db psql -U etl_user -d etl_db -c "CREATE DATABASE etl_test"

# Run the suite (needs the .env from step 1):
GROQ_API_KEY= GEMINI_API_KEY= pytest tests      # blank keys: no test needs a provider
```

The tests use `etl_test` on port 5433 and Redis DB 15 on port 6380 by default;
`TEST_POSTGRES_DSN` and `TEST_REDIS_URL` override them. DB 15 is flushed before and after
each test, and the suite refuses Redis DB 0 and port 6379.

### Running the app and the worker on the host

The API only queues jobs; the **worker** runs them. Without a worker, `POST /ingest` still
returns 202 but the job stays `PENDING`, and `POST /ingest/sync` ends in a 504. With
`db` and `redis` up:

```bash
source .venv/bin/activate
uvicorn app.main:app --port 8000            # terminal 1
python -m app.workers.worker_manager        # terminal 2
```

Stop the worker with Ctrl+C: it finishes its current jobs first (up to 30 s). Run only one
worker process per Redis; a second one waits until the first has gone. After killing a
worker (`kill -9`), a new one starts consuming within 45 s and picks up the interrupted
job after 60 s.

```bash
curl -s -X POST localhost:8000/ingest -H 'Content-Type: application/json' \
  -d '{"table": "orders", "payload": {"order_id": 1}}'      # {"job_id": "...", "status": "PENDING"}
curl -s localhost:8000/jobs/<job_id>                        # status, current_node, result
curl -s localhost:8000/queue/depth
driftengine system health                                   # the same from the CLI
```

The API answers only to the host names in `ALLOWED_HOSTS` (default `localhost`,
`127.0.0.1`, `app`); anything else gets 400. It has no authentication.

---

## 3. Bootstrap the dashboard database

This is a **one-time step** on first setup. It creates the `dashboard_db`
database used by the Analysis page to persist Gemini analysis sessions.

The API and the worker create the tables of `etl_db` themselves when they start, but not
this one.

```bash
# Step 1 — create the database
sudo docker compose exec -T db psql -U etl_user -d etl_db \
  -c "CREATE DATABASE dashboard_db;"

# Step 2 — create the table
sudo docker compose exec -T db psql -U etl_user -d dashboard_db \
  < scripts/bootstrap_dashboard_db.sql
```

Expected output:
```
CREATE DATABASE
CREATE TABLE
CREATE INDEX
```

You only need to run this once. The data persists in the Docker volume across
restarts. To reset it, run
`DROP DATABASE dashboard_db;` first (this deletes the saved analyses), then the same two commands.

---

## 4. Verify the backend API

Confirm all endpoints are responding before starting the frontend:

```bash
# Health check
curl -s http://localhost:8000/dashboard/health | python3 -m json.tool

# Should return:
# { "api": "ok", "database": "ok", "checked_at": "..." }
```

Run the full endpoint checklist:

```bash
curl -s http://localhost:8000/dashboard/stats | python3 -m json.tool
curl -s http://localhost:8000/dashboard/databases | python3 -m json.tool
curl -s "http://localhost:8000/dashboard/databases/etl_db/tables" | python3 -m json.tool
curl -s "http://localhost:8000/dashboard/analysis/history" | python3 -m json.tool
```

If `health` returns `"database": "error"`, the API cannot reach
PostgreSQL. Check `docker compose -p driftengine ps db` and `POSTGRES_DSN`. The API
reconnects by itself once the database is back.

---

## 5. Start the frontend dashboard

The dashboard runs directly on your machine (not in Docker) on port 9999.

Install dependencies — only needed on first run or after `package.json` changes:

```bash
cd dashboard
npm install
```

Start the dev server:

```bash
npm run dev
```

Open your browser at **http://localhost:9999**

The pages:

| Page | URL | What it shows |
|---|---|---|
| Overview | `http://localhost:9999/` | Health badges, system stats, database jump |
| Explorer & History | `http://localhost:9999/explorer` | Live schema, sample data, migration timeline |
| Pipeline | `http://localhost:9999/pipeline` | The architecture, scripted scenarios, and a live job |
| Payload Tester | `http://localhost:9999/tester` | Send JSON payloads to `/ingest/sync`, see schema diffs |
| Job Queue | `http://localhost:9999/jobs` | Jobs, filters, and the full result of each |
| Review Queue | `http://localhost:9999/review` | Approve or reject type changes, resolve dead letters |
| Analysis | `http://localhost:9999/analysis` | Run Gemini analysis, view history |

> The frontend connects to the backend at `http://localhost:8000`. Both must
> be running at the same time for the dashboard to work.

---

## Stopping the system

Stop the frontend: `Ctrl+C` in the terminal running `npm run dev`.

Stop the Docker services:

```bash
# Stop containers but keep data
sudo docker compose down

# Stop and delete all data (full reset)
sudo docker compose down -v
```

---

## Docker autostart — recommended one-time configuration

By default Docker starts automatically on boot and the project containers
restart with it. On a developer machine this is usually unwanted — you want
full control over when the system is running.

**Disable Docker engine autostart:**
```bash
sudo systemctl disable docker
sudo systemctl disable docker.socket
```

Verify:
```bash
sudo systemctl is-enabled docker
# returns: disabled
```

Docker stays installed. Start it manually when you need it:
```bash
sudo systemctl start docker
```

**Disable container autostart:**

The `docker-compose.yml` sets `restart: unless-stopped` on every container.
This means they start automatically whenever Docker starts. To prevent that,
run this once after the containers have been created:

```bash
sudo docker update --restart=no driftengine-db-1 driftengine-redis-1
```

After this, `sudo docker compose up -d` still works normally — you just have
to run it explicitly instead of it happening automatically.

> **Note:** This `docker update` command changes the live container config.
> If you ever recreate the containers from scratch (`docker compose down` then
> `docker compose up --build`), you will need to run it again since new
> containers inherit the `restart: unless-stopped` policy from
> `docker-compose.yml`.

---

## Ports reference

All of them listen on 127.0.0.1 only and cannot be reached from another machine.

| Service | Port | Address |
|---|---|---|
| FastAPI backend | 8000 | http://localhost:8000 |
| Worker metrics | 8001 | http://localhost:8001/metrics |
| React dashboard | 9999 | http://localhost:9999 |
| PostgreSQL (host) | 5433 | localhost:5433 (container-internal: db:5432) |
| Redis (host) | 6380 | localhost:6380 (container-internal: redis:6379) |
| Prometheus | 9090 | http://localhost:9090 |
| Grafana (host) | 3001 | http://localhost:3001 (container-internal: grafana:3000) |

---

## Troubleshooting

**`permission denied` when running docker commands**
Add your user to the docker group: `sudo usermod -aG docker $USER`, then log
out and back in. Or prefix all docker commands with `sudo`.

**App container stuck at `(health: starting)` for more than 2 minutes**
```bash
sudo docker compose logs app --tail=30
```
Look for Python import errors or database connection failures. Most common
cause is a missing or malformed `.env` file.

**A job stays `PENDING`, or `/ingest/sync` ends in a 504**
No worker is running. Start `python -m app.workers.worker_manager`.

**`400 Invalid host header`**
The request used a host name that is not in `ALLOWED_HOSTS`.

**`502 Bad Gateway` on `POST /dashboard/analysis`**
The Gemini API call failed; the API's log has the reason. Most likely cause is an invalid or expired `GEMINI_API_KEY` in your `.env`, or an
exhausted free-tier quota (429).

**Frontend shows blank page or network errors**
Confirm the backend is running: `curl http://localhost:8000/health`
Confirm the dev server is on the right port: the terminal output should show
`Local: http://localhost:9999/`.

**`CREATE DATABASE` fails with `role "postgres" does not exist`**
Use `etl_user` instead of `postgres` — the default superuser in this setup is
`etl_user`, not `postgres`. The commands in Step 3 already use `etl_user`.

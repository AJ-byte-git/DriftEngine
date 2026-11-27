"""app/cli/commands/system.py"""
import asyncio

import httpx
import typer
from rich.markup import escape
from rich.table import Table
from rich.text import Text

from app.cli.output import (
    cprint,
    err_console,
    friendly_error,
    print_error,
    print_json,
    set_json_errors,
    set_quiet,
)
from app.cli.util import emit, run_command, status_text

app = typer.Typer(no_args_is_help=True)

# The API row probes the running FastAPI server (read-only GET /health).
API_BASE_URL = "http://localhost:8000"
API_TIMEOUT_S = 2.0
REDIS_TIMEOUT_S = 2.0
DB_TIMEOUT_S = 3.0

# Values that render as a muted "– <value>" instead of a red "● <value>".
_MUTED_VALUES = {"not configured", "not running", "unreachable"}


def _run(coro):
    return asyncio.run(coro)


def _short(text: str, limit: int = 120) -> str:
    """First line of an error message, truncated — never a traceback."""
    line = (text.strip().splitlines() or [""])[0]
    return line if len(line) <= limit else line[: limit - 1] + "…"


@app.command("health")
def health(
    json_out: bool = typer.Option(False, "--json", help="Output as JSON"),
    quiet: bool = typer.Option(False, "--quiet", "-q", help="Suppress output"),
):
    """Check database connectivity and system health."""
    set_quiet(quiet)
    set_json_errors(json_out)
    try:
        result = _run(_health_impl())
    except KeyboardInterrupt:
        raise typer.Exit(0)
    except Exception as exc:
        print_error(friendly_error(exc))

    db_ok = result["database"] == "ok"
    if quiet:
        if not db_ok:
            err_console.print(f"Error: database: {_short(result['database'])}")
    elif json_out:
        print_json(result)
    else:
        _render(result)

    # Only the database decides the exit code; API and Redis are informational.
    # (Raised outside the try above: typer.Exit is a RuntimeError subclass.)
    if not db_ok:
        raise typer.Exit(1)


async def _probe_api() -> str:
    """GET {API_BASE_URL}/health → 'ok' | 'not running' | 'error: <reason>'. Never raises."""
    try:
        async with httpx.AsyncClient(timeout=API_TIMEOUT_S) as client:
            resp = await client.get(f"{API_BASE_URL}/health")
        if resp.status_code != 200:
            return f"error: HTTP {resp.status_code}"
        try:
            body = resp.json()
        except ValueError:
            return "error: unexpected response"
        if isinstance(body, dict) and body.get("status") == "ok":
            return "ok"
        return "error: unexpected response"
    except (httpx.ConnectError, httpx.ConnectTimeout):
        return "not running"
    except httpx.TimeoutException:
        return "error: timeout"
    except Exception as exc:
        return f"error: {_short(str(exc)) or exc.__class__.__name__}"


async def _probe_redis() -> str:
    """Ping settings.redis_url → 'ok' | 'not configured' | 'unreachable'. Never raises."""
    try:
        from app.config import settings

        redis_url = getattr(settings, "redis_url", None)
        if not redis_url:
            return "not configured"
        import redis.asyncio as aioredis

        client = aioredis.from_url(
            redis_url,
            socket_connect_timeout=REDIS_TIMEOUT_S,
            socket_timeout=REDIS_TIMEOUT_S,
        )
        try:
            await asyncio.wait_for(client.ping(), timeout=REDIS_TIMEOUT_S)
        finally:
            try:
                await client.aclose()
            except Exception:
                pass
        return "ok"
    except Exception:
        return "unreachable"


async def _db_failure_reason() -> str:
    import psycopg

    from app.cli.db import _conninfo

    try:
        conn = await psycopg.AsyncConnection.connect(
            _conninfo(), connect_timeout=int(DB_TIMEOUT_S)
        )
    except Exception as exc:
        return f"error: {_short(str(exc)) or exc.__class__.__name__}"
    await conn.close()
    return f"error: timed out after {DB_TIMEOUT_S:g}s"


async def _probe_db() -> str:
    """SELECT 1 through the CLI pool → 'ok' | 'error: <reason>'."""
    from app.cli.db import close_cli_pool, get_cli_conn

    async def _select_one() -> None:
        async with get_cli_conn() as conn:
            await conn.execute("SELECT 1")

    try:
        await asyncio.wait_for(_select_one(), timeout=DB_TIMEOUT_S)
        return "ok"
    except asyncio.TimeoutError:
        # The pool only says "timed out" — one direct connect attempt gives the
        # actual reason (connection refused, auth failed, ...).
        return await _db_failure_reason()
    except Exception as exc:
        return f"error: {_short(str(exc)) or exc.__class__.__name__}"
    finally:
        try:
            await close_cli_pool()
        except Exception:
            pass


async def _health_impl() -> dict:
    # Import settings first and let a configuration error (e.g. POSTGRES_DSN
    # missing) propagate to the command, which reports it without a traceback.
    import app.cli.db  # noqa: F401

    api, database, redis_state = await asyncio.gather(
        _probe_api(), _probe_db(), _probe_redis()
    )
    return {"api": api, "database": database, "redis": redis_state}


def _status_cell(value: str) -> str:
    if value == "ok":
        return "[success]● ok[/success]"
    if value in _MUTED_VALUES:
        return f"[muted]– {value}[/muted]"
    return f"[error]● {escape(value)}[/error]"


def _render(result: dict) -> None:
    t = Table(show_header=False, box=None, padding=(0, 2))
    t.add_column("key", style="bold")
    t.add_column("value")

    t.add_row("API", _status_cell(result["api"]))
    t.add_row("Database", _status_cell(result["database"]))
    t.add_row("Redis", _status_cell(result["redis"]))

    cprint()
    cprint("  [bold]System Health[/bold]")
    cprint()
    cprint(t)
    cprint()


# ── system stats ─────────────────────────────────────────────────────────────
# The queries are COPIED from app/routers/dashboard.py dashboard_stats() (the
# router is never imported).  One deliberate difference: `ingestion_jobs` (added
# by B1, after that query was written) is excluded from the user-table count, as
# it is a system table.  Output keys match the dashboard's /dashboard/stats JSON.

_SYSTEM_TABLES = (
    "schema_migration_log", "dlq_ingestion_failures", "column_presence_log",
    "vector_drift_memory", "vector_semantic_graph", "analysis_sessions",
    "ingestion_jobs",
)

_STATS_QUERIES: tuple[tuple[str, str, tuple], ...] = (
    (
        "total_tables",
        """
        SELECT COUNT(*)
        FROM information_schema.tables
        WHERE table_schema = 'public'
          AND table_type = 'BASE TABLE'
          AND table_name <> ALL(%s)
        """,
        (list(_SYSTEM_TABLES),),
    ),
    ("total_migrations", "SELECT COUNT(*) FROM schema_migration_log", ()),
    (
        "pending_review_count",
        "SELECT COUNT(*) FROM schema_migration_log WHERE status = 'PENDING_REVIEW'",
        (),
    ),
    ("dlq_count", "SELECT COUNT(*) FROM dlq_ingestion_failures", ()),
    ("vector_memory_count", "SELECT COUNT(*) FROM vector_drift_memory", ()),
    ("semantic_graph_entries", "SELECT COUNT(*) FROM vector_semantic_graph", ()),
    (
        "stale_column_candidates",
        "SELECT COUNT(*) FROM column_presence_log WHERE status = 'STALE_COLUMN_CANDIDATE'",
        (),
    ),
)

# key → (label, highlight style when the count is above zero)
_STATS_LAYOUT: tuple[tuple[str, str, str | None], ...] = (
    ("total_tables", "User tables", None),
    ("total_migrations", "Total migrations", None),
    ("pending_review_count", "Pending review", "warning"),  # amber
    ("dlq_count", "DLQ records", "error"),                  # red
    ("vector_memory_count", "Vector memory", None),
    ("semantic_graph_entries", "Semantic graph", None),
    ("stale_column_candidates", "Stale columns", "warning"),  # amber
)


@app.command("stats")
def stats(
    json_out: bool = typer.Option(False, "--json", help="Output as JSON"),
    quiet: bool = typer.Option(False, "--quiet", "-q", help="Suppress output"),
):
    """Show system statistics (tables, migrations, DLQ, memory)."""
    run_command(_stats_impl, json_out, json_out=json_out, quiet=quiet)


async def _stats_impl(json_out: bool) -> None:
    from app.cli.db import get_cli_conn

    result: dict[str, int] = {}
    async with get_cli_conn() as conn:
        for key, query, params in _STATS_QUERIES:
            cur = await conn.execute(query, params)
            result[key] = (await cur.fetchone())[0]

    def render() -> None:
        t = Table(show_header=False, box=None, padding=(0, 2))
        t.add_column("label")
        t.add_column("value", justify="right")
        for key, label, highlight in _STATS_LAYOUT:
            value = result[key]
            t.add_row(label, Text(f"{value:,}", style=highlight if highlight and value else ""))
        cprint()
        cprint("  [bold]System Statistics[/bold]")
        cprint()
        cprint(t)
        cprint()

    emit(json_out, result, render)


# ── system circuit-breakers ──────────────────────────────────────────────────

REDIS_READ_TIMEOUT_S = 2.0


async def _read_breakers() -> dict[str, tuple[str | None, int]] | None:
    """provider → (state or None if the key is absent, failure_count).

    Read-only (GET only).  Returns None if Redis is not configured/reachable.
    """
    from app.config import settings
    from app.resilience.circuit_breaker import PROVIDERS, key

    if not getattr(settings, "redis_url", None):
        return None
    import redis.asyncio as aioredis

    client = aioredis.from_url(
        settings.redis_url,
        decode_responses=True,
        socket_connect_timeout=REDIS_READ_TIMEOUT_S,
        socket_timeout=REDIS_READ_TIMEOUT_S,
    )
    try:
        out: dict[str, tuple[str | None, int]] = {}
        for provider in PROVIDERS:
            state = await asyncio.wait_for(
                client.get(key(provider, "state")), timeout=REDIS_READ_TIMEOUT_S
            )
            failures = await asyncio.wait_for(
                client.get(key(provider, "failure_count")), timeout=REDIS_READ_TIMEOUT_S
            )
            out[provider] = (state, int(failures) if failures else 0)
        return out
    except Exception:  # noqa: BLE001 — Redis is optional: any failure = "not configured"
        return None
    finally:
        try:
            await client.aclose()
        except Exception:  # noqa: BLE001
            pass


@app.command("circuit-breakers")
def circuit_breakers(
    json_out: bool = typer.Option(False, "--json", help="Output as JSON"),
    quiet: bool = typer.Option(False, "--quiet", "-q", help="Suppress output"),
):
    """Show circuit-breaker state per LLM/embedding provider (from Redis)."""
    run_command(_breakers_impl, json_out, json_out=json_out, quiet=quiet)


async def _breakers_impl(json_out: bool) -> None:
    from app.config import settings
    from app.resilience.circuit_breaker import PROVIDERS

    readings = await _read_breakers()
    window_s = settings.circuit_window_s

    rows = []
    for provider in PROVIDERS:
        if readings is None:
            rows.append({"provider": provider, "state": None, "failures": None,
                         "window_s": window_s, "configured": False, "never_tripped": False})
            continue
        state, failures = readings[provider]
        rows.append({"provider": provider, "state": state or "CLOSED", "failures": failures,
                     "window_s": window_s, "configured": True, "never_tripped": state is None})

    def render() -> None:
        t = Table(box=None, padding=(0, 2), header_style="bold")
        for header in ("Provider", "State", "Failures", "Window"):
            t.add_column(header)
        for r in rows:
            if not r["configured"]:
                t.add_row(Text(r["provider"], style="cyan"), Text("– not configured", style="muted"),
                          Text("–", style="muted"), Text("–", style="muted"))
                continue
            state_cell = status_text(r["state"])
            if r["never_tripped"]:
                state_cell.append(" (never tripped)", style="muted")
            t.add_row(Text(r["provider"], style="cyan"), state_cell,
                      Text(str(r["failures"])), Text(f"{r['window_s']}s"))
        cprint()
        cprint("  [bold]Circuit Breakers[/bold]")
        cprint()
        cprint(t)
        cprint()

    emit(json_out, rows, render)

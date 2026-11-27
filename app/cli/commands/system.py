"""app/cli/commands/system.py"""
import asyncio

import httpx
import typer
from rich.markup import escape
from rich.table import Table

from app.cli.output import (
    cprint,
    err_console,
    friendly_error,
    print_error,
    print_json,
    set_json_errors,
    set_quiet,
)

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

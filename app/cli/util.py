"""
app/cli/util.py
───────────────
Helpers shared by the read-only commands (cli-agent.md §4–§5, cli-spec.md §6):

  • validate_table_name — the one identifier check, used by every command
  • fmt_age / fmt_duration — "2m ago", "5.1s"
  • status_text — status colouring (cli-spec.md §6 colour table)
  • run_command — the async pattern: asyncio.run + pool cleanup + error mapping
  • fetch_all / fetch_one — read helpers returning dict rows
  • truncate_lines — "first N lines, then (M more lines)"

Nothing here imports app.config / app.cli.db at module level, so `--help` works
without a .env (config errors surface inside commands, without a traceback).
"""
from __future__ import annotations

import asyncio
import re
import sys
from datetime import datetime, timezone
from typing import Any, Awaitable, Callable

import typer
from rich.text import Text

from app.cli.output import (
    cprint,
    friendly_error,
    is_quiet,
    print_error,
    print_json,
    set_json_errors,
    set_quiet,
)

__all__ = [
    "CliError",
    "emit",
    "fetch_all",
    "fetch_one",
    "fmt_age",
    "fmt_duration",
    "run_command",
    "status_text",
    "truncate_lines",
    "validate_table_name",
]


class CliError(Exception):
    """A user-facing failure: the message is printed (no traceback), exit code 1."""


# ── Identifier validation ────────────────────────────────────────────────────

# fullmatch, not match(r"^…$"): `$` also matches before a trailing newline, so
# "orders\n" would slip through (the H1 lesson).
_IDENTIFIER = re.compile(r"[A-Za-z_][A-Za-z0-9_]*")


def validate_table_name(name: str) -> str:
    """Return *name* if it is a safe PostgreSQL identifier, else raise CliError."""
    if not isinstance(name, str) or not _IDENTIFIER.fullmatch(name):
        raise CliError(f"Invalid table name: {name!r}")
    return name


# ── Time formatting ──────────────────────────────────────────────────────────


def _aware(dt: datetime) -> datetime:
    return dt if dt.tzinfo else dt.replace(tzinfo=timezone.utc)


def fmt_age(dt: datetime | None, *, now: datetime | None = None, suffix: bool = True) -> str:
    """'5s ago' / '2m ago' / '1h ago' / '3d ago'; '—' for None."""
    if dt is None:
        return "—"
    seconds = max(0, int((_aware(now or datetime.now(timezone.utc)) - _aware(dt)).total_seconds()))
    if seconds < 60:
        value = f"{seconds}s"
    elif seconds < 3600:
        value = f"{seconds // 60}m"
    elif seconds < 86400:
        value = f"{seconds // 3600}h"
    else:
        value = f"{seconds // 86400}d"
    return f"{value} ago" if suffix else value


def fmt_duration(start: datetime | None, end: datetime | None) -> str:
    """'5.1s' / '2m 05s' / '1h 02m'; '—' unless both ends are known."""
    if start is None or end is None:
        return "—"
    seconds = max(0.0, (_aware(end) - _aware(start)).total_seconds())
    if seconds < 60:
        return f"{seconds:.1f}s"
    if seconds < 3600:
        return f"{int(seconds // 60)}m {int(seconds % 60):02d}s"
    return f"{int(seconds // 3600)}h {int(seconds % 3600 // 60):02d}m"


# ── Status colouring (cli-spec.md §6) ────────────────────────────────────────

# Theme style names are defined in app/cli/output.py.
_STATUS_STYLES = {
    # green
    "SUCCESS": "success", "APPLIED": "success", "CLOSED": "success", "RESOLVED": "success",
    # bold blue
    "RUNNING": "node.active",
    # yellow
    "PENDING_REVIEW": "warning", "STALE_COLUMN_CANDIDATE": "warning", "HALF_OPEN": "warning",
    # red
    "DB_UNAVAILABLE": "error",
    "DLQ": "error", "FAILED": "error", "CRASHED": "error", "OPEN": "error",
    "ROLLED_BACK": "error",
    # dim
    "PENDING": "muted",
}


def status_text(value: str | None) -> Text:
    """*value* as a Text styled by status; unknown / empty values are dim.

    A Text (not markup) so values from the database can never inject markup.
    """
    if not value:
        return Text("—", style="muted")
    return Text(value, style=_STATUS_STYLES.get(value.upper(), "muted"))


# ── Reading ──────────────────────────────────────────────────────────────────


async def fetch_all(conn, sql: str, params: tuple | list | None = None) -> list[dict[str, Any]]:
    from psycopg.rows import dict_row

    async with conn.cursor(row_factory=dict_row) as cur:
        await cur.execute(sql, params)
        return await cur.fetchall()


async def fetch_one(conn, sql: str, params: tuple | list | None = None) -> dict[str, Any] | None:
    rows = await fetch_all(conn, sql, params)
    return rows[0] if rows else None


def truncate_lines(text: str | None, limit: int) -> tuple[str, int]:
    """First *limit* lines of *text* and the number of lines left out."""
    lines = (text or "").splitlines()
    return "\n".join(lines[:limit]), max(0, len(lines) - limit)


# ── Output / command plumbing ────────────────────────────────────────────────


def emit(json_out: bool, data: Any, render: Callable[[], None]) -> None:
    """--json → one JSON document on stdout; otherwise call *render*. --quiet → nothing."""
    if is_quiet():
        return
    if json_out:
        print_json(data)
    else:
        render()


async def _run_and_close(coro: Awaitable[Any]) -> Any:
    """Await *coro*, then close the CLI pool (it is bound to this event loop)."""
    try:
        return await coro
    finally:
        db = sys.modules.get("app.cli.db")  # never import it here: it needs settings
        if db is not None:
            try:
                await db.close_cli_pool()
            except Exception:  # noqa: BLE001 — cleanup must not mask the real error
                pass


def run_command(
    impl: Callable[..., Awaitable[Any]],
    *args: Any,
    json_out: bool = False,
    quiet: bool = False,
) -> Any:
    """Run ``impl(*args)`` under the standard CLI error policy (cli-agent.md §4).

    Returns what *impl* returned.
    Ctrl+C → exit 0.  CliError / any other exception → one-line error on stderr
    (``{"error": …}`` with --json), exit 1.  No traceback ever reaches the user.
    """
    set_quiet(quiet)
    set_json_errors(json_out)
    try:
        return asyncio.run(_run_and_close(impl(*args)))
    except KeyboardInterrupt:
        cprint("\n[muted]Interrupted.[/muted]")
        raise typer.Exit(0)
    except CliError as exc:
        print_error(str(exc))
    except Exception as exc:  # noqa: BLE001 — the CLI never shows a traceback
        print_error(friendly_error(exc))

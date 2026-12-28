"""
app/cli/util.py
───────────────
Helpers shared by the read-only commands (cli-agent.md §4–§5, cli-spec.md §6):

  • validate_table_name — the one identifier check, used by every command
  • fmt_age / fmt_duration — "2m ago", "5.1s"
  • status_text — status colouring (cli-spec.md §6 colour table)
  • command_errors / run_command — the error policy, and the async pattern around it
  • Submission — what Ctrl+C says about a job that was, or may have been, sent
  • print_result / http_error / plain — shared by `ingest send` and the watch panel
  • fetch_all / fetch_one — read helpers returning dict rows
  • truncate_lines — "first N lines, then (M more lines)"

Nothing here imports app.config / app.cli.db at module level, so `--help` works
without a .env (config errors surface inside commands, without a traceback).
"""
from __future__ import annotations

import asyncio
import json
import re
import sys
import unicodedata
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any, Awaitable, Callable, Iterator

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
    "Submission",
    "check_hint",
    "command_errors",
    "emit",
    "fetch_all",
    "fetch_one",
    "fmt_age",
    "fmt_duration",
    "http_error",
    "json_object",
    "plain",
    "print_result",
    "run_async",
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


def plain(value: Any) -> str:
    """*value* on one line with control characters removed.

    For text from the API or the user: a newline or a terminal escape in it must
    not move the cursor or restyle the output.
    """
    text = " ".join(str(value).split())
    return "".join("?" if unicodedata.category(c) == "Cc" else c for c in text)


# ── API responses ────────────────────────────────────────────────────────────


def check_hint(job_id: str) -> str:
    """The two lines every message about a job ends with."""
    return f"Job id: {job_id}\n  Check it with: driftengine jobs inspect {job_id}"


def json_object(resp) -> dict:
    """The body of an httpx response if it is a JSON object, else {}."""
    try:
        body = resp.json()
    except ValueError:
        return {}
    return body if isinstance(body, dict) else {}


def http_error(resp, job_id: str | None = None) -> str:
    """The API's own ``detail``, plus Retry-After and the job id when known."""
    body = json_object(resp)
    detail = body.get("detail")
    if detail is None:
        detail = (resp.text.strip().splitlines() or [resp.reason_phrase])[0][:200]
    elif not isinstance(detail, str):
        detail = json.dumps(detail)
    lines = [f"HTTP {resp.status_code}: {detail}"]
    retry_after = resp.headers.get("Retry-After")
    if retry_after:
        lines.append(f"Retry-After: {retry_after} seconds")
    job_id = job_id or body.get("job_id") or resp.headers.get("X-Job-ID")
    if job_id:
        lines.append(check_hint(job_id))
    return "\n  ".join(lines)


# ── Ingest result ────────────────────────────────────────────────────────────

_RESULT_ICONS = {
    "SUCCESS": ("✓", "success"),
    "DLQ": ("✗", "error"),
    "PENDING_REVIEW": ("⚠", "warning"),
    "DB_UNAVAILABLE": ("✗", "error"),
}


def print_result(
    json_out: bool,
    *,
    job_id: str | None,
    table: str,
    terminal: str,
    reason: str | None,
    duration_s: float | None,
) -> None:
    """The result of one job: a single line, or the object of cli-spec.md §4.1."""

    def render() -> None:
        icon, style = _RESULT_ICONS.get(terminal, ("?", "muted"))
        duration = "—" if duration_s is None else f"{duration_s:.1f}s"
        line = Text.assemble(
            "  ", (icon, style), "  ", status_text(plain(terminal)), "  ",
            (plain(table), "cyan"), "  ", (duration, "muted"), "  ",
            (f"(job: {plain(job_id or '—')})", "muted"),
        )
        if reason:
            line.append("  " + plain(reason))
        cprint()
        cprint(line, soft_wrap=True)
        cprint()

    emit(
        json_out,
        {
            "job_id": job_id,
            "table": table,
            "terminal_status": terminal,
            "terminal_reason": reason,
            "duration_s": None if duration_s is None else round(duration_s, 1),
        },
        render,
    )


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


def run_async(coro: Awaitable[Any]) -> Any:
    """``asyncio.run(coro)``, closing the CLI pool before the event loop ends."""
    return asyncio.run(_run_and_close(coro))


@dataclass
class Submission:
    """How far a command got, so that Ctrl+C can say what became of the job."""

    job_id: str | None = None
    sent: bool = False

    def interrupted_message(self) -> str:
        if self.job_id:
            return f"Interrupted. The job is not affected.\n  {check_hint(self.job_id)}"
        if self.sent:
            return (
                "Interrupted before the API answered, so the job id is unknown.\n"
                "  The job may have been enqueued: check `driftengine jobs list`."
            )
        return "Interrupted; nothing was sent."


@contextmanager
def command_errors(
    *,
    json_out: bool = False,
    quiet: bool = False,
    interrupted: Callable[[], str] | None = None,
) -> Iterator[None]:
    """The standard CLI error policy (cli-agent.md §4) around a block.

    CliError / any other exception → one-line error on stderr (``{"error": …}``
    with --json), exit 1.  No traceback ever reaches the user.

    Ctrl+C → exit 0, or, when *interrupted* is given (the outcome of the command
    is then unknown, so it must not look like success), its message and exit 130.
    """
    set_quiet(quiet)
    set_json_errors(json_out)
    try:
        yield
    except KeyboardInterrupt:
        if interrupted is not None:
            print_error(interrupted(), exit_code=130)
        if not json_out:  # with --json, stdout holds only JSON
            cprint("\n[muted]Interrupted.[/muted]")
        raise typer.Exit(0)
    except typer.Exit:  # a RuntimeError, so it must be let through before Exception
        raise
    except CliError as exc:
        print_error(str(exc))
    except Exception as exc:  # noqa: BLE001 — the CLI never shows a traceback
        print_error(friendly_error(exc))


def run_command(
    impl: Callable[..., Awaitable[Any]],
    *args: Any,
    json_out: bool = False,
    quiet: bool = False,
    interrupted: Callable[[], str] | None = None,
) -> Any:
    """Run ``impl(*args)`` under :func:`command_errors`; returns what *impl* returned."""
    with command_errors(json_out=json_out, quiet=quiet, interrupted=interrupted):
        return run_async(impl(*args))

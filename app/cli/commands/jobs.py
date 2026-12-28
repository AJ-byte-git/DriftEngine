"""app/cli/commands/jobs.py — `jobs list | inspect | track` (all read-only)."""
import json
from typing import Optional

import typer
from rich.panel import Panel
from rich.text import Text

from app.cli.output import cprint, field_grid, print_records
from app.cli.util import (
    CliError,
    Submission,
    emit,
    fetch_all,
    fmt_age,
    fmt_duration,
    run_command,
    status_text,
    truncate_lines,
)

app = typer.Typer(no_args_is_help=True)

# Columns come from ingestion_jobs in app/db/metadata_tables.py.
JOB_STATUSES = ("ALL", "PENDING", "RUNNING", "SUCCESS", "FAILED", "CRASHED")

_LIST_SQL = """
    SELECT id, source_id, target_table, status, terminal_status,
           enqueued_at, started_at, completed_at
    FROM ingestion_jobs
"""

_INSPECT_SQL = """
    SELECT id, source_id, target_table, status, terminal_status, terminal_reason,
           enqueued_at, started_at, completed_at, worker_id, raw_payload, result
    FROM ingestion_jobs
    WHERE id = %s
"""

_JSON_PREVIEW_LINES = 12


def _short_id(job_id: str) -> str:
    return job_id if len(job_id) <= 9 else job_id[:8] + "…"


# ── jobs list ────────────────────────────────────────────────────────────────


@app.command("list")
def list_jobs(
    status: str = typer.Option("ALL", "--status", "-s", help=" | ".join(JOB_STATUSES)),
    limit: int = typer.Option(20, "--limit", "-n", min=1, help="Maximum jobs"),
    json_out: bool = typer.Option(False, "--json", help="Output as JSON"),
    quiet: bool = typer.Option(False, "--quiet", "-q", help="Suppress output"),
):
    """List recent ingestion jobs (newest first)."""
    run_command(_list_impl, status, limit, json_out, json_out=json_out, quiet=quiet)


async def _list_impl(status: str, limit: int, json_out: bool) -> None:
    import psycopg.errors

    from app.cli.db import get_cli_conn

    status = status.upper()
    if status not in JOB_STATUSES:
        raise CliError(f"Invalid --status {status!r}; expected one of: {', '.join(JOB_STATUSES)}")

    query, params = _LIST_SQL, []
    if status != "ALL":
        query, params = query + " WHERE status = %s", [status]
    query += " ORDER BY enqueued_at DESC NULLS LAST, id DESC LIMIT %s"
    params.append(limit)

    try:
        async with get_cli_conn() as conn:
            rows = await fetch_all(conn, query, params)
    except psycopg.errors.UndefinedTable:
        # Graceful degradation (cli-agent.md §7): the table predates this database.
        emit(
            json_out,
            [],
            lambda: cprint(
                "[muted]Job queue not available — ingestion_jobs table not yet created.[/muted]"
            ),
        )
        return

    jobs = [{**r, "duration_s": _duration_s(r)} for r in rows]

    def render() -> None:
        cprint()
        if not rows:
            msg = "No jobs yet" if status == "ALL" else f"No {status} jobs"
            cprint(f"  [muted]{msg}[/muted]")
            cprint()
            return
        cells = [
            (
                Text(_short_id(r["id"]), style="cyan"),
                Text(r["source_id"]),
                Text(r["target_table"], style="cyan"),
                status_text(r["status"]),
                Text(fmt_duration(r["started_at"], r["completed_at"])),
                Text(fmt_age(r["enqueued_at"]), style="muted"),
            )
            for r in rows
        ]
        print_records(("ID", "Source", "Table", "Status", "Duration", "Age"), cells)
        cprint()

    emit(json_out, jobs, render)


def _duration_s(row: dict) -> float | None:
    if row["started_at"] is None or row["completed_at"] is None:
        return None
    return round((row["completed_at"] - row["started_at"]).total_seconds(), 3)


# ── jobs inspect ─────────────────────────────────────────────────────────────


@app.command("inspect")
def inspect(
    job_id: str = typer.Argument(..., help="Job id (or a unique prefix of it)", show_default=False),
    json_out: bool = typer.Option(False, "--json", help="Output as JSON"),
    quiet: bool = typer.Option(False, "--quiet", "-q", help="Suppress output"),
):
    """Show every field of one job."""
    run_command(_inspect_impl, job_id, json_out, json_out=json_out, quiet=quiet)


async def _find_job(conn, job_id: str) -> dict:
    """Exact id match, else a unique prefix (the list view shows ids shortened)."""
    rows = await fetch_all(conn, _INSPECT_SQL, (job_id,))
    if not rows and len(job_id) >= 4:
        escaped = job_id.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_")
        rows = await fetch_all(
            conn,
            _INSPECT_SQL.replace("WHERE id = %s", "WHERE id LIKE %s ESCAPE '\\' LIMIT 2"),
            (escaped + "%",),
        )
        if len(rows) > 1:
            raise CliError(f"Job id prefix {job_id!r} is ambiguous; give more characters.")
    if not rows:
        raise CliError(f"Job not found: {job_id}")
    return rows[0]


async def _inspect_impl(job_id: str, json_out: bool) -> None:
    import psycopg.errors

    from app.cli.db import get_cli_conn

    try:
        async with get_cli_conn() as conn:
            job = await _find_job(conn, job_id)
    except psycopg.errors.UndefinedTable:
        raise CliError("Job queue not available — ingestion_jobs table not yet created.") from None

    def preview(value) -> Text:
        if value is None:
            return Text("—", style="muted")
        shown, more = truncate_lines(json.dumps(value, indent=2, default=str), _JSON_PREVIEW_LINES)
        text = Text(shown)
        if more:
            text.append(f"\n({more} more lines — use --json for the full record)", style="muted")
        return text

    def render() -> None:
        grid = field_grid()
        grid.add_row("id", Text(job["id"], style="cyan"))
        grid.add_row("source_id", Text(job["source_id"]))
        grid.add_row("target_table", Text(job["target_table"], style="cyan"))
        grid.add_row("status", status_text(job["status"]))
        grid.add_row("terminal_status", status_text(job["terminal_status"]))
        # Verbatim: DLQ_WRITE_FAILED: / LLM_CIRCUIT_OPEN reasons must read as stored.
        grid.add_row("terminal_reason", Text(job["terminal_reason"] or "—", style="" if job["terminal_reason"] else "muted"))
        for field in ("enqueued_at", "started_at", "completed_at"):
            value = job[field]
            cell = Text("—", style="muted") if value is None else Text.assemble(
                value.isoformat(timespec="seconds"), "  ", (f"({fmt_age(value)})", "muted")
            )
            grid.add_row(field, cell)
        grid.add_row("duration", Text(fmt_duration(job["started_at"], job["completed_at"])))
        grid.add_row("worker_id", Text(job["worker_id"] or "—", style="" if job["worker_id"] else "muted"))
        grid.add_row("raw_payload", preview(job["raw_payload"]))
        grid.add_row("result", preview(job["result"]))
        cprint()
        cprint(Panel(grid, title=f"Job {_short_id(job['id'])}", title_align="left", padding=(1, 2)))
        cprint()

    emit(json_out, {**job, "duration_s": _duration_s(job)}, render)


# ── jobs track ───────────────────────────────────────────────────────────────


@app.command("track")
def track(
    job_id: str = typer.Argument(..., help="Full job id", show_default=False),
    json_out: bool = typer.Option(False, "--json", help="Output only the final result, as JSON"),
    quiet: bool = typer.Option(False, "--quiet", "-q", help="Suppress output"),
    timeout: Optional[float] = typer.Option(
        None, "--timeout", help="Stop watching after this many seconds; the job keeps running", show_default=False
    ),
):
    """Follow a job's pipeline until it finishes; exit 0 only for SUCCESS."""
    from app.cli.tui.watch import watch_panel

    async def follow() -> str:
        return await watch_panel(job_id, json_out=json_out, timeout=timeout)

    submission = Submission(job_id=job_id, sent=True)
    terminal = run_command(
        follow, json_out=json_out, quiet=quiet, interrupted=submission.interrupted_message
    )
    if terminal != "SUCCESS":
        raise typer.Exit(1)

"""app/cli/commands/dlq.py — `dlq list | inspect` (read-only); resolve is Phase 5."""
import json

import typer
from rich.console import Group
from rich.panel import Panel
from rich.syntax import Syntax
from rich.table import Table
from rich.text import Text

from app.cli.output import cprint
from app.cli.util import (
    CliError,
    emit,
    fetch_all,
    fmt_age,
    run_command,
    status_text,
    truncate_lines,
    validate_table_name,
)

app = typer.Typer(no_args_is_help=True)

# Columns come from dlq_ingestion_failures in app/db/metadata_tables.py.
_LIST_SQL = """
    SELECT id, failed_at, target_table, failure_reason, retry_count, resolved
    FROM dlq_ingestion_failures
"""

_INSPECT_SQL = """
    SELECT id, failed_at, target_table, failure_reason, pg_error_message,
           pg_traceback, retry_count, last_attempted_sql, raw_payload,
           rag_context_used, resolved
    FROM dlq_ingestion_failures
    WHERE id = %s
"""

_TRACEBACK_LINES = 3
_JSON_PREVIEW_LINES = 12


@app.command("list")
def list_dlq(
    table: str | None = typer.Option(None, "--table", "-t", help="Only this target table"),
    all_: bool = typer.Option(False, "--all", "-a", help="Include resolved entries"),
    json_out: bool = typer.Option(False, "--json", help="Output as JSON"),
    quiet: bool = typer.Option(False, "--quiet", "-q", help="Suppress output"),
):
    """List dead-letter-queue entries (unresolved by default)."""
    run_command(_list_impl, table, all_, json_out, json_out=json_out, quiet=quiet)


async def _list_impl(table: str | None, all_: bool, json_out: bool) -> None:
    from app.cli.db import get_cli_conn

    clauses, params = [], []
    if not all_:
        clauses.append("resolved = FALSE")
    if table is not None:
        validate_table_name(table)
        clauses.append("target_table = %s")
        params.append(table)
    query = _LIST_SQL + (" WHERE " + " AND ".join(clauses) if clauses else "")
    query += " ORDER BY failed_at DESC, id DESC"

    async with get_cli_conn() as conn:
        rows = await fetch_all(conn, query, params)

    def render() -> None:
        cprint()
        unresolved = sum(1 for r in rows if not r["resolved"])
        if not rows:
            cprint("  [muted]No DLQ entries.[/muted]" if all_ else "  [muted]No unresolved DLQ entries.[/muted]")
            cprint()
            return
        counts = f"{len(rows)} total, {unresolved} unresolved" if all_ else f"{unresolved} unresolved"
        cprint(f"  DLQ entries   ({counts})")
        cprint()
        t = Table(box=None, padding=(0, 2), header_style="bold")
        for header in ("ID", "Table", "Reason", "Retries", "Age") + (("Resolved",) if all_ else ()):
            t.add_column(header)
        for r in rows:
            cells = [
                Text(str(r["id"]), style="bold"),
                Text(r["target_table"], style="cyan"),
                Text(r["failure_reason"], style="error" if not r["resolved"] else "muted"),
                Text(str(r["retry_count"])),
                Text(fmt_age(r["failed_at"], suffix=False), style="muted"),
            ]
            if all_:
                cells.append(status_text("RESOLVED") if r["resolved"] else Text("no", style="muted"))
            t.add_row(*cells)
        cprint(t)
        cprint()

    emit(json_out, rows, render)


@app.command("inspect")
def inspect(
    dlq_id: int = typer.Argument(..., help="DLQ entry id"),
    json_out: bool = typer.Option(False, "--json", help="Output as JSON"),
    quiet: bool = typer.Option(False, "--quiet", "-q", help="Suppress output"),
):
    """Show one DLQ entry in full."""
    run_command(_inspect_impl, dlq_id, json_out, json_out=json_out, quiet=quiet)


async def _inspect_impl(dlq_id: int, json_out: bool) -> None:
    from app.cli.db import get_cli_conn

    async with get_cli_conn() as conn:
        rows = await fetch_all(conn, _INSPECT_SQL, (dlq_id,))
    if not rows:
        raise CliError(f"DLQ entry not found: {dlq_id}")
    row = rows[0]

    def json_preview(value) -> Text:
        if value is None:
            return Text("—", style="muted")
        shown, more = truncate_lines(json.dumps(value, indent=2, default=str), _JSON_PREVIEW_LINES)
        text = Text(shown)
        if more:
            text.append(f"\n({more} more lines — use --json for the full record)", style="muted")
        return text

    def render() -> None:
        grid = Table.grid(padding=(0, 2))
        grid.add_column(style="bold", no_wrap=True)
        grid.add_column()
        grid.add_row("id", Text(str(row["id"])))
        grid.add_row("target_table", Text(row["target_table"], style="cyan"))
        grid.add_row("failure_reason", Text(row["failure_reason"], style="error"))
        grid.add_row("resolved", status_text("RESOLVED") if row["resolved"] else Text("no", style="warning"))
        grid.add_row("retry_count", Text(str(row["retry_count"])))
        grid.add_row("failed_at", Text.assemble(
            row["failed_at"].isoformat(timespec="seconds"), "  ", (f"({fmt_age(row['failed_at'])})", "muted")
        ))
        grid.add_row("pg_error_message", Text(row["pg_error_message"] or "—", style="" if row["pg_error_message"] else "muted"))
        grid.add_row("raw_payload", json_preview(row["raw_payload"]))
        grid.add_row("rag_context_used", json_preview(row["rag_context_used"]))

        parts = [grid]
        if row["last_attempted_sql"]:
            parts += [
                Text("\nlast_attempted_sql", style="bold"),
                Syntax(row["last_attempted_sql"], "sql", theme="monokai", word_wrap=True, padding=(0, 1)),
            ]
        if row["pg_traceback"]:
            shown, more = truncate_lines(row["pg_traceback"], _TRACEBACK_LINES)
            tb = Text(shown)
            if more:
                tb.append(f"\n({more} more lines)", style="muted")
            parts += [Text("\npg_traceback", style="bold"), tb]
        cprint()
        cprint(Panel(Group(*parts), title=f"DLQ #{row['id']}", title_align="left", padding=(1, 2)))
        cprint()

    emit(json_out, row, render)


# ── resolve: Phase 5 (over HTTP) ─────────────────────────────────────────────


@app.command("resolve")
def resolve(
    dlq_id: int = typer.Argument(..., help="DLQ entry id"),
    reviewer: str = typer.Option(None, "--reviewer", "-r", help="Reviewer name"),
    yes: bool = typer.Option(False, "--yes", "-y", help="Skip confirmation"),
):
    """Mark a DLQ entry resolved (available in Phase 5)."""
    cprint("[muted](available in Phase 5)[/muted]")

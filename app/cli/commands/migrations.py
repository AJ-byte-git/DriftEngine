"""app/cli/commands/migrations.py — `migrations list` (read-only); approve/reject are Phase 5."""
import re

import typer
from rich.table import Table
from rich.text import Text

from app.cli.output import cprint
from app.cli.util import CliError, emit, fetch_all, fmt_age, run_command, status_text

app = typer.Typer(no_args_is_help=True)

# schema_migration_log.status as written by app/execution/ddl_runner.py
# (APPLIED | PENDING_REVIEW) and the review endpoint in app/routers/dashboard.py
# (APPLIED | ROLLED_BACK).
MIGRATION_STATUSES = ("PENDING_REVIEW", "APPLIED", "ROLLED_BACK")

_LIST_SQL = """
    SELECT id, applied_at, table_name, drift_type, status, ddl_statement,
           llm_generated, semantic_note, reviewed_by
    FROM schema_migration_log
"""

_DDL_PREVIEW_CHARS = 60


@app.command("list")
def list_migrations(
    status: str = typer.Option(
        "PENDING_REVIEW", "--status", "-s", help="PENDING_REVIEW (default) | APPLIED | ROLLED_BACK | ALL"
    ),
    json_out: bool = typer.Option(False, "--json", help="Output as JSON"),
    quiet: bool = typer.Option(False, "--quiet", "-q", help="Suppress output"),
):
    """List schema migrations (pending review by default)."""
    run_command(_list_impl, status, json_out, json_out=json_out, quiet=quiet)


async def _list_impl(status: str, json_out: bool) -> None:
    from app.cli.db import get_cli_conn

    status = status.upper()
    if status != "ALL" and status not in MIGRATION_STATUSES:
        raise CliError(
            f"Invalid --status {status!r}; expected one of: ALL, {', '.join(MIGRATION_STATUSES)}"
        )
    query, params = _LIST_SQL, ()
    if status != "ALL":
        query, params = query + " WHERE status = %s", (status,)
    query += " ORDER BY applied_at DESC, id DESC"

    async with get_cli_conn() as conn:
        rows = await fetch_all(conn, query, params)

    def render() -> None:
        cprint()
        if not rows:
            what = "migrations" if status == "ALL" else f"{status} migrations"
            cprint(f"  [muted]No {what}.[/muted]")
            cprint()
            return
        label = "Migrations" if status == "ALL" else f"Migrations ({status})"
        cprint(f"  {label}   ({len(rows)})")
        cprint()
        t = Table(box=None, padding=(0, 2), header_style="bold")
        for header in ("ID", "Table", "Drift type", "Status", "Age", "DDL"):
            t.add_column(header)
        for r in rows:
            ddl = re.sub(r"\s+", " ", r["ddl_statement"]).strip()
            if len(ddl) > _DDL_PREVIEW_CHARS:
                ddl = ddl[: _DDL_PREVIEW_CHARS - 1] + "…"
            t.add_row(
                Text(str(r["id"]), style="bold"),
                Text(r["table_name"], style="cyan"),
                Text(r["drift_type"]),
                status_text(r["status"]),
                Text(fmt_age(r["applied_at"]), style="muted"),
                Text(ddl),
            )
        cprint(t)
        cprint()

    emit(json_out, rows, render)


# ── Write commands: Phase 5 (over HTTP) ──────────────────────────────────────


def _phase5_stub() -> None:
    cprint("[muted](available in Phase 5)[/muted]")


@app.command("approve")
def approve(
    migration_id: int = typer.Argument(..., help="Migration id"),
    reviewer: str = typer.Option(None, "--reviewer", "-r", help="Reviewer name"),
    yes: bool = typer.Option(False, "--yes", "-y", help="Skip confirmation"),
):
    """Approve a pending migration (available in Phase 5)."""
    _phase5_stub()


@app.command("reject")
def reject(
    migration_id: int = typer.Argument(..., help="Migration id"),
    reviewer: str = typer.Option(None, "--reviewer", "-r", help="Reviewer name"),
    yes: bool = typer.Option(False, "--yes", "-y", help="Skip confirmation"),
):
    """Reject a pending migration (available in Phase 5)."""
    _phase5_stub()

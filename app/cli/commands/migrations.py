"""app/cli/commands/migrations.py — `migrations list | approve | reject`.

`list` reads the database; approve and reject go over HTTP (app/cli/writes.py).
"""
import re

import typer
from rich.padding import Padding
from rich.text import Text

from app.cli.output import console, cprint, field_grid, print_records, sql_text
from app.cli.util import (
    CliError,
    command_errors,
    emit,
    fetch_all,
    fmt_age,
    plain,
    run_async,
    run_command,
    status_text,
)
from app.cli.writes import Write, confirm, read_row, require_confirmable, reviewer_name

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
        records = []
        for r in rows:
            ddl = re.sub(r"\s+", " ", r["ddl_statement"]).strip()
            if len(ddl) > _DDL_PREVIEW_CHARS:
                ddl = ddl[: _DDL_PREVIEW_CHARS - 1] + "…"
            records.append((
                Text(str(r["id"]), style="bold"),
                Text(r["table_name"], style="cyan"),
                Text(r["drift_type"]),
                status_text(r["status"]),
                Text(fmt_age(r["applied_at"]), style="muted"),
                Text(ddl),
            ))
        print_records(("ID", "Table", "Drift type", "Status", "Age", "DDL"), records)
        cprint()

    emit(json_out, rows, render)


# ── approve / reject ─────────────────────────────────────────────────────────

_REVIEW_SQL = """
    SELECT id, table_name, column_name, ddl_statement, status
    FROM schema_migration_log
    WHERE id = %s
"""

# (action, the row has a column_name).  column_name is set on a proposal that has
# not been run; rows without one are older ones whose DDL had already run.
_CONSEQUENCES = {
    ("approve", True): "Approving runs this DDL and changes the column type. "
                       "This cannot be undone.",
    ("approve", False): "This DDL has already run. Approving only changes the log.",
    ("reject", True): "Rejecting is permanent: no further proposal will be made "
                      "for this column.",
    ("reject", False): "This DDL has already run and is not undone. "
                       "Rejecting only changes the log.",
}


@app.command("approve")
def approve(
    migration_id: int = typer.Argument(..., help="Migration id", show_default=False),
    reviewer: str | None = typer.Option(
        None, "--reviewer", "-r", help="Your name (asked if left out)", show_default=False
    ),
    yes: bool = typer.Option(False, "--yes", "-y", help="Do not ask for confirmation"),
    json_out: bool = typer.Option(False, "--json", help="Output as JSON (needs --yes)"),
    quiet: bool = typer.Option(False, "--quiet", "-q", help="Suppress output"),
):
    """Approve a pending migration; a proposed type change is then run."""
    _review(migration_id, "approve", reviewer, yes=yes, json_out=json_out, quiet=quiet)


@app.command("reject")
def reject(
    migration_id: int = typer.Argument(..., help="Migration id", show_default=False),
    reviewer: str | None = typer.Option(
        None, "--reviewer", "-r", help="Your name (asked if left out)", show_default=False
    ),
    yes: bool = typer.Option(False, "--yes", "-y", help="Do not ask for confirmation"),
    json_out: bool = typer.Option(False, "--json", help="Output as JSON (needs --yes)"),
    quiet: bool = typer.Option(False, "--quiet", "-q", help="Suppress output"),
):
    """Reject a pending migration."""
    _review(migration_id, "reject", reviewer, yes=yes, json_out=json_out, quiet=quiet)


def _review(
    migration_id: int,
    action: str,
    reviewer: str | None,
    *,
    yes: bool,
    json_out: bool,
    quiet: bool,
) -> None:
    write = Write(check="driftengine migrations list --status ALL")
    with command_errors(json_out=json_out, quiet=quiet, interrupted=write.interrupted_message):
        row = read_row(_REVIEW_SQL, migration_id)
        if row is None:
            raise CliError(f"Migration #{migration_id} not found.")
        if row["status"] != "PENDING_REVIEW":
            raise CliError(
                f"Migration #{migration_id} is not waiting for review "
                f"(status {row['status']}). Nothing was sent."
            )
        if action == "approve":
            _require_approvable(row)
        require_confirmable(yes, json_out)
        name = reviewer_name(reviewer, json_out)
        if not yes:
            _show_for_review(row, action)
            confirm(f"{action.capitalize()} migration #{migration_id}?")

        result = run_async(write.patch(
            f"/dashboard/migration/{migration_id}/review",
            {"action": action, "reviewer_name": name},
        ))
        if not isinstance(result.get("status"), str):
            raise CliError(f"Unexpected response from the API.\n  {write.unknown()}")
        result["executed"] = result.get("executed") is True

        def render() -> None:
            line = Text.assemble(
                "  ", ("✓", "success"), f"  Migration #{migration_id} ",
                "approved" if action == "approve" else "rejected",
                " by ", (plain(result.get("reviewed_by") or name), "bold"), ".",
            )
            if result["executed"]:
                line.append(" The DDL was run.")
            elif action == "approve":
                line.append(" No DDL was run; only the log changed.")
            cprint()
            cprint(line, soft_wrap=True)
            cprint()

        emit(json_out, result, render)


def _require_approvable(row: dict) -> None:
    """Refuse an approval the server would answer with 409 (ddl_runner.is_approvable).

    A row with a column_name is run when approved, and only a type change of that
    column may run: older versions also proposed ADD COLUMN.
    """
    if row["column_name"] is None:
        return
    from app.validation.allowlist import check_ddl_target

    allowed = check_ddl_target(
        row["ddl_statement"], row["table_name"], row["column_name"], type_change_only=True
    )
    if not allowed.passed:
        raise CliError(
            f"Migration #{row['id']} can only be rejected, not approved: "
            f"{plain(allowed.failure_reason)}. Nothing was sent.\n"
            f"  Reject it with: driftengine migrations reject {row['id']}"
        )


def _show_for_review(row: dict, action: str) -> None:
    """What is about to be changed.  console, not cprint: --quiet must not hide a question."""
    grid = field_grid()
    grid.add_row("table", Text(plain(row["table_name"]), style="cyan"))
    column = row["column_name"]
    grid.add_row("column", Text("—", style="muted") if column is None else Text(plain(column), style="cyan"))
    grid.add_row("status", status_text(row["status"]))

    console.print(f"\n  Migration #{row['id']}\n", style="bold")
    console.print(Padding(grid, (0, 0, 0, 2)))
    console.print()
    console.print(Padding(sql_text(row["ddl_statement"]), (0, 2)))
    console.print()
    console.print(Padding(Text(_CONSEQUENCES[action, column is not None], style="warning"), (0, 0, 0, 2)))
    console.print()

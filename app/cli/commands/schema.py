"""app/cli/commands/schema.py — `schema show | history | stale` (read-only)."""
import typer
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
    validate_table_name,
)

app = typer.Typer(no_args_is_help=True)

# Where the SQL comes from: information_schema.columns (show), and the system
# tables defined in app/db/metadata_tables.py (history, stale).
_COLUMNS_SQL = """
    SELECT column_name, data_type, udt_name, character_maximum_length,
           numeric_precision, numeric_scale, is_nullable, column_default
    FROM information_schema.columns
    WHERE table_schema = 'public' AND table_name = %s
    ORDER BY ordinal_position
"""

_HISTORY_SQL = """
    SELECT id, applied_at, table_name, drift_type, status, ddl_statement,
           llm_generated, semantic_note, reviewed_by
    FROM schema_migration_log
    WHERE table_name = %s
    ORDER BY applied_at DESC, id DESC
    LIMIT %s
"""

_STALE_SQL = """
    SELECT table_name, column_name, absent_runs, first_seen_at, last_seen_at, status
    FROM column_presence_log
    WHERE status = 'STALE_COLUMN_CANDIDATE'
"""


_SHORT_TYPES = {
    "timestamp with time zone": "timestamptz",
    "timestamp without time zone": "timestamp",
    "time with time zone": "timetz",
    "time without time zone": "time",
}


def _display_type(col: dict) -> str:
    """information_schema type → a psql-style type, e.g. varchar(20), numeric(18,4)."""
    data_type = col["data_type"]
    if data_type == "USER-DEFINED":
        return col["udt_name"]  # e.g. vector
    if data_type == "ARRAY":
        return col["udt_name"].lstrip("_") + "[]"
    if data_type == "character varying":
        n = col["character_maximum_length"]
        return f"varchar({n})" if n else "varchar"
    if data_type == "character":
        return f"char({col['character_maximum_length'] or 1})"
    if data_type == "numeric" and col["numeric_precision"] is not None:
        return f"numeric({col['numeric_precision']},{col['numeric_scale'] or 0})"
    return _SHORT_TYPES.get(data_type, data_type)


# ── schema show ──────────────────────────────────────────────────────────────


@app.command("show")
def show(
    table: str = typer.Argument(..., help="Table name"),
    json_out: bool = typer.Option(False, "--json", help="Output as JSON"),
    quiet: bool = typer.Option(False, "--quiet", "-q", help="Suppress output"),
):
    """Show a table's columns and row count."""
    run_command(_show_impl, table, json_out, json_out=json_out, quiet=quiet)


async def _show_impl(table: str, json_out: bool) -> None:
    from psycopg import sql

    from app.cli.db import get_cli_conn

    validate_table_name(table)
    async with get_cli_conn() as conn:
        cols = await fetch_all(conn, _COLUMNS_SQL, (table,))
        if not cols:
            raise CliError(f"Table {table!r} not found in the public schema.")
        # Identifier-quoted and already validated above.
        cur = await conn.execute(sql.SQL("SELECT COUNT(*) FROM {}").format(sql.Identifier(table)))
        row_count = (await cur.fetchone())[0]

    columns = [
        {
            "name": c["column_name"],
            "type": _display_type(c),
            "nullable": c["is_nullable"] == "YES",
            "default": c["column_default"],
        }
        for c in cols
    ]

    def render() -> None:
        t = Table(box=None, padding=(0, 2), header_style="bold")
        for header in ("Column", "Type", "Nullable", "Default"):
            t.add_column(header)
        for c in columns:
            t.add_row(
                Text(c["name"], style="cyan"),
                Text(c["type"]),
                Text("YES" if c["nullable"] else "NO"),
                Text(c["default"] or "—", style="" if c["default"] else "muted"),
            )
        cprint()
        cprint(Text.assemble("  Table: ", (table, "bold cyan"), f"   ({row_count:,} rows)"))
        cprint()
        cprint(t)
        cprint()

    emit(json_out, {"table": table, "row_count": row_count, "columns": columns}, render)


# ── schema history ───────────────────────────────────────────────────────────


@app.command("history")
def history(
    table: str = typer.Argument(..., help="Table name"),
    limit: int = typer.Option(20, "--limit", "-n", min=1, help="Maximum entries"),
    json_out: bool = typer.Option(False, "--json", help="Output as JSON"),
    quiet: bool = typer.Option(False, "--quiet", "-q", help="Suppress output"),
):
    """Show a table's migration history (DDL from schema_migration_log)."""
    run_command(_history_impl, table, limit, json_out, json_out=json_out, quiet=quiet)


async def _history_impl(table: str, limit: int, json_out: bool) -> None:
    from app.cli.db import get_cli_conn

    validate_table_name(table)
    async with get_cli_conn() as conn:
        rows = await fetch_all(conn, _HISTORY_SQL, (table, limit))

    def render() -> None:
        cprint()
        if not rows:
            cprint(Text.assemble("  No migrations recorded for ", (table, "cyan")), style="muted")
            cprint()
            return
        cprint(Text.assemble(
            "  Migration history: ", (table, "bold cyan"), f"   ({len(rows)} entries)"
        ))
        for r in rows:
            cprint()
            cprint(Text.assemble(
                (f"  #{r['id']}", "bold"), "   ",
                (fmt_age(r["applied_at"]), "muted"), "   ",
                (r["drift_type"], "cyan"), "   ",
                status_text(r["status"]),
            ))
            cprint(Syntax(r["ddl_statement"], "sql", theme="monokai", word_wrap=True, padding=(0, 1)))
        cprint()

    emit(json_out, rows, render)


# ── schema stale ─────────────────────────────────────────────────────────────


@app.command("stale")
def stale(
    table: str | None = typer.Option(None, "--table", "-t", help="Only this table"),
    json_out: bool = typer.Option(False, "--json", help="Output as JSON"),
    quiet: bool = typer.Option(False, "--quiet", "-q", help="Suppress output"),
):
    """List STALE_COLUMN_CANDIDATE columns (never auto-dropped)."""
    run_command(_stale_impl, table, json_out, json_out=json_out, quiet=quiet)


async def _stale_impl(table: str | None, json_out: bool) -> None:
    from app.cli.db import get_cli_conn

    query, params = _STALE_SQL, ()
    if table is not None:
        validate_table_name(table)
        query, params = query + " AND table_name = %s", (table,)
    query += " ORDER BY table_name, column_name"
    async with get_cli_conn() as conn:
        rows = await fetch_all(conn, query, params)

    def render() -> None:
        cprint()
        if not rows:
            cprint("  No stale column candidates.", style="muted")
            cprint()
            return
        t = Table(box=None, padding=(0, 2), header_style="bold")
        for header in ("Table", "Column", "Absent runs", "Last seen"):
            t.add_column(header)
        for r in rows:
            t.add_row(
                Text(r["table_name"], style="cyan"),
                Text(r["column_name"], style="cyan"),
                Text(str(r["absent_runs"]), style="warning"),
                Text(fmt_age(r["last_seen_at"]), style="muted"),
            )
        cprint(f"  Stale column candidates   ({len(rows)})")
        cprint()
        cprint(t)
        cprint()

    emit(json_out, rows, render)

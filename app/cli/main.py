"""
app/cli/main.py
───────────────
Typer root app — registers all command groups and short aliases.
"""
import typer

from app.cli import compat
from app.cli.commands import ingest, jobs, schema, migrations, dlq, system

compat.apply(ingest.app, jobs.app, schema.app, migrations.app, dlq.app, system.app)

app = typer.Typer(
    name="driftengine",
    help="DriftEngine — Autonomous Schema Drift & ETL Migration Engine",
    add_completion=False,
    no_args_is_help=True,
    pretty_exceptions_enable=False,  # CLI handles exceptions itself
)

app.add_typer(ingest.app,     name="ingest",     help="Send a payload through the pipeline")
app.add_typer(jobs.app,       name="jobs",        help="Inspect and track async jobs")
app.add_typer(schema.app,     name="schema",      help="Inspect table schemas and migrations")
app.add_typer(migrations.app, name="migrations",  help="Approve or reject pending migrations")
app.add_typer(dlq.app,        name="dlq",         help="Inspect and resolve DLQ entries")
app.add_typer(system.app,     name="system",      help="Health, stats, circuit breakers")

# Short aliases — hidden from top-level --help
app.add_typer(ingest.app,  name="i",   hidden=True)
app.add_typer(jobs.app,    name="j",   hidden=True)
app.add_typer(schema.app,  name="s",   hidden=True)
app.add_typer(system.app,  name="sys", hidden=True)

if __name__ == "__main__":
    app()

"""
app/cli/output.py
─────────────────
Shared rich console and output helpers.
All CLI output must go through console.print() or print_error().
Never use print() directly.
"""
import json
import os
import sys
import unicodedata
from datetime import date, datetime
from typing import Any, Iterable, Sequence

from rich.console import Console
from rich.panel import Panel
from rich.syntax import Syntax
from rich.table import Table
from rich.text import Text
from rich.theme import Theme

THEME = Theme({
    "success":      "bold green",
    "error":        "bold red",
    "warning":      "bold yellow",
    "info":         "bold cyan",
    "muted":        "dim",
    "node.active":  "bold blue",
    "node.done":    "green",
    "node.error":   "red",
    "node.pending": "dim white",
    "node.skipped": "dim",
})

console = Console(theme=THEME)

err_console = Console(stderr=True, style="bold red")

# Module-level quiet flag — set by commands that receive --quiet
_quiet: bool = False

# Module-level JSON-errors flag — set by commands that receive --json. While
# set, print_error() writes {"error": "..."} to stderr instead of styled text.
_json_errors: bool = False


def set_quiet(value: bool) -> None:
    global _quiet
    _quiet = value


def is_quiet() -> bool:
    return _quiet


def set_json_errors(value: bool) -> None:
    global _json_errors
    _json_errors = value


def cprint(*args, **kwargs) -> None:
    """console.print() that respects --quiet flag."""
    if not _quiet:
        console.print(*args, **kwargs)


def _json_default(value: Any) -> str:
    """Datetimes as ISO-8601; anything else non-serialisable (Decimal, UUID…) as str."""
    if isinstance(value, (datetime, date)):
        return value.isoformat()
    return str(value)


def print_json(data: Any) -> None:
    """Write data as JSON to stdout (no rich formatting, no color).

    Uses sys.stdout.write rather than print() — the CLI never calls print().
    """
    text = json.dumps(data, indent=2, default=_json_default) + "\n"
    try:
        sys.stdout.write(text)
        sys.stdout.flush()
    except BrokenPipeError:
        # The reader is gone (`... | head`). Without this the flush at exit
        # fails again and Python prints the exception.
        os.dup2(os.open(os.devnull, os.O_WRONLY), sys.stdout.fileno())
        sys.exit(1)


def print_error(message: str, exit_code: int = 1) -> None:
    """Print the error to stderr and exit.

    The message is printed literally: it can quote the user's own keys or an API's
    ``detail``, where ``[...]`` is text, not rich markup.

    Styled text normally; with --json (``set_json_errors(True)``) a single
    ``{"error": "<message>"}`` object, as cli-spec.md §6 requires.
    """
    if _json_errors:
        sys.stderr.write(json.dumps({"error": message}) + "\n")
        sys.stderr.flush()
    else:
        # soft_wrap: no inserted line breaks, so a command in the message can be copied.
        err_console.print(f"\n  Error: {message}\n", markup=False, emoji=False, soft_wrap=True)
    sys.exit(exit_code)


POSTGRES_DSN_MISSING = (
    "POSTGRES_DSN not set.\n"
    "  Run from the project root where .env lives, or set POSTGRES_DSN in your shell."
)


def friendly_error(exc: BaseException) -> str:
    """Turn an exception into a short, traceback-free message for the user.

    A pydantic ValidationError raised while importing app.config with no .env /
    POSTGRES_DSN becomes the exact message from cli-spec.md §7.
    """
    errors = getattr(exc, "errors", None)
    if callable(errors):
        try:
            missing = [str(e.get("loc", ("",))[0]) for e in errors()]
        except Exception:
            missing = []
        if any(name.lower() == "postgres_dsn" for name in missing):
            return POSTGRES_DSN_MISSING
        if missing:
            names = ", ".join(n.upper() for n in missing)
            return (
                f"Missing required setting(s): {names}.\n"
                "  Run from the project root where .env lives, or set them in your shell."
            )
    text = str(exc).strip() or exc.__class__.__name__
    return text.splitlines()[0] if text else exc.__class__.__name__


def is_tty() -> bool:
    """True if stdin is an interactive terminal."""
    return sys.stdin.isatty()


def terminal_width() -> int:
    return console.width


def should_use_vertical(min_width: int = 80) -> bool:
    return console.width < min_width


# ── Layout ───────────────────────────────────────────────────────────────────


def field_grid() -> Table:
    """An empty two-column grid for one record: label, value."""
    grid = Table.grid(padding=(0, 2))
    grid.add_column(style="bold", no_wrap=True)
    grid.add_column(overflow="fold")   # the default, "ellipsis", cuts long words off
    return grid


def _fields_panel(fields: Iterable[tuple[str, Any]]) -> Panel:
    grid = field_grid()
    for label, value in fields:
        grid.add_row(label, value)
    return Panel(grid, border_style="dim", padding=(0, 1))


def print_records(headers: Sequence[str], rows: Sequence[Sequence[Any]]) -> None:
    """A table of records; under 80 columns, one field per line (cli-spec.md §6)."""
    if should_use_vertical():
        for row in rows:
            cprint(_fields_panel(zip(headers, row)))
        return
    table = Table(box=None, padding=(0, 2), header_style="bold")
    for header in headers:
        table.add_column(header, overflow="fold")
    for row in rows:
        table.add_row(*row)
    cprint(table)


def print_fields(fields: Sequence[tuple[str, Any]], *, justify: str = "left") -> None:
    """Named values, one per line; boxed under 80 columns like the records."""
    if should_use_vertical():
        cprint(_fields_panel(fields))
        return
    table = Table(show_header=False, box=None, padding=(0, 2))
    table.add_column("label", style="bold")
    table.add_column("value", justify=justify, overflow="fold")
    for label, value in fields:
        table.add_row(label, value)
    cprint(table)


def sql_text(statement: str) -> Text:
    """*statement* highlighted as a Text, which wraps without losing characters.

    Printing rich.Syntax(word_wrap=True) drops characters where it wraps.  Control
    characters other than newline and tab become "?": they could hide part of the
    statement.
    """
    shown = "".join(
        c if c in "\n\t" or unicodedata.category(c) != "Cc" else "?"
        for c in statement.replace("\r\n", "\n")
    )
    text = Syntax("", "sql", theme="monokai", word_wrap=True).highlight(shown)
    text.rstrip()
    return text

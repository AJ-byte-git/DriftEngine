"""app/cli/commands/ingest.py — `ingest send`: one payload through POST /ingest/sync.

The body on the wire is the user's own text: either the file as read, or (bare
object + --table) that text wrapped in ``{"table": ..., "payload": ...}``.  It is
parsed here only to decide which of the two it is, and never re-serialised:
that would silently drop duplicate keys, which the API rejects.
"""
import codecs
import json
import sys
import time
from pathlib import Path
from typing import Optional

import httpx
import typer
from rich.text import Text

from app.cli.commands import system
from app.cli.output import cprint, err_console, is_quiet, is_tty
from app.cli.util import CliError, emit, run_command, status_text, validate_table_name

app = typer.Typer(no_args_is_help=True)

# Longer than the API's own wait (INGEST_SYNC_TIMEOUT_S, 110 s), so its 504 arrives first.
RESPONSE_TIMEOUT_S = 120.0
CONNECT_TIMEOUT_S = 5.0

# What the API reads from a body; any other top-level key would be ignored by it.
_ENVELOPE_KEYS = {"table", "payload", "source_id"}

_ICONS = {
    "SUCCESS": ("✓", "success"),
    "DLQ": ("✗", "error"),
    "PENDING_REVIEW": ("⚠", "warning"),
    "DB_UNAVAILABLE": ("✗", "error"),
}


# ── Request body ─────────────────────────────────────────────────────────────


def _read_input(file: Optional[Path]) -> bytes:
    if file is None or str(file) == "-":
        if file is None and is_tty():
            raise CliError(
                "Provide a JSON file path or pipe via stdin.\n"
                "  Usage: driftengine ingest send payload.json --table orders"
            )
        return sys.stdin.buffer.read()
    if not file.exists():
        raise CliError(f"File not found: {file}")
    try:
        return file.read_bytes()
    except OSError as exc:
        raise CliError(f"Cannot read {file}: {exc.strerror or exc}") from None


def build_body(raw: bytes, table: Optional[str]) -> bytes:
    """The bytes to POST for the input *raw* and the ``--table`` value."""
    if table is not None:
        validate_table_name(table)
    # A byte order mark is legal in front of a document, not in the middle of a wrapped one.
    text = raw.removeprefix(codecs.BOM_UTF8)
    try:
        root = json.loads(text.decode("utf-8"))
    except UnicodeDecodeError:
        raise CliError("Invalid JSON: the input is not UTF-8 text.") from None
    except (ValueError, RecursionError) as exc:
        raise CliError(f"Invalid JSON: {exc}") from None
    if not isinstance(root, dict):
        raise CliError("JSON must be an object at the top level.")

    if "table" not in root:
        if table is None:
            raise CliError('Provide --table or include a "table" key in the JSON.')
        if root.keys() == {"payload"}:
            raise CliError(
                'The only key is "payload", so --table would create a column called "payload".\n'
                '  Send {"table": ..., "payload": {...}}, or pass the fields without "payload".'
            )
        return b'{"table": %s, "payload": %s}' % (json.dumps(table).encode(), text)

    # The API lower-cases table names, so "Orders" and "orders" are one table.
    own = root["table"]
    if table is not None and not (isinstance(own, str) and own.lower() == table.lower()):
        raise CliError(f'--table is {table!r} but the file\'s "table" is {own!r}.')
    if "payload" not in root:
        raise CliError(
            'The JSON has a "table" key but no "payload".\n'
            '  Send {"table": ..., "payload": {...}}, or remove "table" and pass --table.'
        )
    ignored = sorted(root.keys() - _ENVELOPE_KEYS)
    if ignored:
        raise CliError(
            f'The API would ignore these keys beside "table" and "payload": '
            f'{", ".join(ignored)}.\n  Move them inside "payload" or remove them.'
        )
    return raw


# ── HTTP ─────────────────────────────────────────────────────────────────────


async def _post(body: bytes) -> httpx.Response:
    base = system.API_BASE_URL
    try:
        async with httpx.AsyncClient(
            timeout=httpx.Timeout(RESPONSE_TIMEOUT_S, connect=CONNECT_TIMEOUT_S)
        ) as client:
            return await client.post(
                f"{base}/ingest/sync",
                content=body,
                headers={"Content-Type": "application/json"},
            )
    except (httpx.ConnectError, httpx.ConnectTimeout):
        raise CliError(
            f"FastAPI server not reachable at {base.removeprefix('http://')}.\n"
            "  Start with: uvicorn app.main:app --reload\n"
            "  and the worker: python -m app.workers.worker_manager"
        ) from None
    except httpx.TimeoutException:
        raise CliError(
            f"No answer from the API within {RESPONSE_TIMEOUT_S:g}s.\n"
            "  The job may still be queued or running: check `driftengine jobs list`."
        ) from None
    except httpx.HTTPError as exc:
        raise CliError(
            f"The request to the API failed: {str(exc) or exc.__class__.__name__}\n"
            "  The job may have been enqueued: check `driftengine jobs list`."
        ) from None


def _json_object(resp: httpx.Response) -> dict:
    try:
        body = resp.json()
    except ValueError:
        return {}
    return body if isinstance(body, dict) else {}


def _http_error(resp: httpx.Response) -> str:
    """The API's own ``detail``, plus Retry-After and the job id when it sent them."""
    body = _json_object(resp)
    detail = body.get("detail")
    if detail is None:
        detail = (resp.text.strip().splitlines() or [resp.reason_phrase])[0][:200]
    elif not isinstance(detail, str):
        detail = json.dumps(detail)
    lines = [f"HTTP {resp.status_code}: {detail}"]
    retry_after = resp.headers.get("Retry-After")
    if retry_after:
        lines.append(f"Retry-After: {retry_after} seconds")
    job_id = body.get("job_id") or resp.headers.get("X-Job-ID")
    if job_id:
        lines.append(f"Job id: {job_id}")
        lines.append(f"Check it with: driftengine jobs inspect {job_id}")
    return "\n  ".join(lines)


# ── ingest send ──────────────────────────────────────────────────────────────


@app.command("send")
def send(
    file: Optional[Path] = typer.Argument(None, help="JSON file path, or - for stdin"),
    table: Optional[str] = typer.Option(
        None, "--table", "-t", help='Target table (when the JSON has no "table" key)'
    ),
    watch: bool = typer.Option(False, "--watch", "-w", help="Live pipeline panel (not available yet)"),
    json_out: bool = typer.Option(False, "--json", help="Output as JSON"),
    quiet: bool = typer.Option(False, "--quiet", "-q", help="Suppress output"),
    yes: bool = typer.Option(False, "--yes", "-y", help="Skip confirmation (nothing asks yet)"),
):
    """Send a JSON payload through the pipeline and wait for the result."""
    terminal = run_command(
        _send_impl, file, table, watch, json_out, json_out=json_out, quiet=quiet
    )
    if terminal != "SUCCESS":
        raise typer.Exit(1)


async def _send_impl(
    file: Optional[Path], table: Optional[str], watch: bool, json_out: bool
) -> str:
    """Send, print the result, and return the terminal status."""
    body = build_body(_read_input(file), table)
    if watch and not is_quiet():
        # stderr: with --json, stdout holds only the result.
        err_console.print("--watch is not available yet; showing the result only.", style="yellow")

    started = time.monotonic()
    resp = await _post(body)
    duration = time.monotonic() - started
    if resp.status_code != 200:
        raise CliError(_http_error(resp))
    result = _json_object(resp)
    if "terminal_status" not in result:
        raise CliError("Unexpected response from the API: not an ingest result.")

    job_id = resp.headers.get("X-Job-ID")
    terminal = result["terminal_status"] or "UNKNOWN"
    reason = result.get("terminal_reason")
    target = result.get("table") or table or "—"

    def render() -> None:
        icon, style = _ICONS.get(terminal, ("?", "muted"))
        line = Text.assemble(
            "  ", (icon, style), "  ", status_text(terminal), "  ", (target, "cyan"),
            "  ", (f"{duration:.1f}s", "muted"), "  ", (f"(job: {job_id or '—'})", "muted"),
        )
        if reason:
            line.append("  " + " ".join(reason.splitlines()))
        cprint()
        cprint(line, soft_wrap=True)
        cprint()

    emit(
        json_out,
        {
            "job_id": job_id,
            "table": target,
            "terminal_status": terminal,
            "terminal_reason": reason,
            "duration_s": round(duration, 1),
        },
        render,
    )
    return terminal

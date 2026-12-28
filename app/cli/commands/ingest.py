"""app/cli/commands/ingest.py — `ingest send`: one payload through the pipeline.

Without --watch: POST /ingest/sync, which answers with the result.  With --watch:
POST /ingest, then the job is followed by app.cli.tui.watch.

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

from app.cli.commands import system
from app.cli.output import is_tty
from app.cli.tui.watch import check_timeout, watch_panel
from app.cli.util import (
    CliError,
    Submission,
    command_errors,
    http_error,
    json_object,
    print_result,
    run_command,
    validate_table_name,
)

app = typer.Typer(no_args_is_help=True)

# Longer than the API's own wait (INGEST_SYNC_TIMEOUT_S, 110 s), so its 504 arrives first.
RESPONSE_TIMEOUT_S = 120.0
# POST /ingest answers as soon as the job is queued.
ENQUEUE_TIMEOUT_S = 30.0
CONNECT_TIMEOUT_S = 5.0

# What the API reads from a body; any other top-level key would be ignored by it.
_ENVELOPE_KEYS = {"table", "payload", "source_id"}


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


async def _post(body: bytes, path: str, timeout_s: float) -> httpx.Response:
    base = system.API_BASE_URL
    try:
        async with httpx.AsyncClient(
            timeout=httpx.Timeout(timeout_s, connect=CONNECT_TIMEOUT_S)
        ) as client:
            return await client.post(
                f"{base}{path}",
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
            f"No answer from the API within {timeout_s:g}s.\n"
            "  The job may still be queued or running: check `driftengine jobs list`."
        ) from None
    except httpx.HTTPError as exc:
        raise CliError(
            f"The request to the API failed: {str(exc) or exc.__class__.__name__}\n"
            "  The job may have been enqueued: check `driftengine jobs list`."
        ) from None


# ── ingest send ──────────────────────────────────────────────────────────────


@app.command("send")
def send(
    file: Optional[Path] = typer.Argument(None, help="JSON file path, or - for stdin", show_default=False),
    table: Optional[str] = typer.Option(
        None, "--table", "-t", help='Target table (when the JSON has no "table" key)', show_default=False
    ),
    watch: bool = typer.Option(False, "--watch", "-w", help="Show the pipeline live while it runs"),
    json_out: bool = typer.Option(False, "--json", help="Output as JSON"),
    quiet: bool = typer.Option(False, "--quiet", "-q", help="Suppress output"),
    yes: bool = typer.Option(False, "--yes", "-y", help="Skip confirmation (nothing asks yet)"),
    timeout: Optional[float] = typer.Option(
        None,
        "--timeout",
        help="With --watch: stop watching after this many seconds; the job keeps running",
        show_default=False,
    ),
):
    """Send a JSON payload through the pipeline and wait for the result."""
    submission = Submission()
    flags = {"json_out": json_out, "quiet": quiet, "interrupted": submission.interrupted_message}
    # Read before the event loop starts: inside it, Ctrl+C cannot break a blocking read.
    with command_errors(**flags):
        if timeout is not None and not watch:
            raise CliError("--timeout only applies with --watch. Nothing was sent.")
        check_timeout(timeout)
        body = build_body(_read_input(file), table)
    if watch:
        terminal = run_command(
            _send_and_watch, body, table, json_out, submission, timeout, **flags
        )
    else:
        terminal = run_command(_send_and_wait, body, table, json_out, submission, **flags)
    if terminal != "SUCCESS":
        raise typer.Exit(1)


async def _send_and_wait(
    body: bytes, table: Optional[str], json_out: bool, submission: Submission
) -> str:
    """POST /ingest/sync, print the result, and return the terminal status."""
    started = time.monotonic()
    submission.sent = True
    resp = await _post(body, "/ingest/sync", RESPONSE_TIMEOUT_S)
    duration = time.monotonic() - started
    if resp.status_code != 200:
        raise CliError(http_error(resp))
    result = json_object(resp)
    if "terminal_status" not in result:
        raise CliError("Unexpected response from the API: not an ingest result.")

    submission.job_id = resp.headers.get("X-Job-ID")
    terminal = result["terminal_status"] or "UNKNOWN"
    print_result(
        json_out,
        job_id=submission.job_id,
        table=result.get("table") or table or "—",
        terminal=terminal,
        reason=result.get("terminal_reason"),
        duration_s=duration,
    )
    return terminal


async def _send_and_watch(
    body: bytes,
    table: Optional[str],
    json_out: bool,
    submission: Submission,
    timeout: Optional[float],
) -> str:
    """POST /ingest, follow the job, and return the terminal status."""
    submission.sent = True
    resp = await _post(body, "/ingest", ENQUEUE_TIMEOUT_S)
    if resp.status_code != 202:
        raise CliError(http_error(resp))
    job_id = json_object(resp).get("job_id")
    if not isinstance(job_id, str) or not job_id:
        raise CliError("Unexpected response from the API: no job_id.")
    submission.job_id = job_id
    return await watch_panel(job_id, table=table, json_out=json_out, timeout=timeout)

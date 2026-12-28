"""
app/cli/tui/watch.py
────────────────────
Follow one job with GET /jobs/{id} until it finishes (`ingest send --watch`,
`jobs track`), drawing a rich.Live panel when stdout is a terminal.

The API reports the nodes, and each frame is drawn from the latest response
alone.  Nothing is guessed or carried over between polls, so a healing node that
appears several times, and a retried job that is PENDING again with no nodes,
need no special handling.
"""
from __future__ import annotations

import asyncio
import math
import re
import sys
import time
from datetime import datetime
from typing import Optional
from urllib.parse import quote

import httpx
from rich.console import Group
from rich.live import Live
from rich.padding import Padding
from rich.panel import Panel
from rich.table import Table
from rich.text import Text

from app.cli.commands import system
from app.cli.output import console, err_console, is_quiet, should_use_vertical
from app.cli.util import (
    CliError,
    check_hint,
    fmt_duration,
    http_error,
    json_object,
    plain,
    print_result,
    status_text,
)

POLL_INTERVAL_S = 1.5
REQUEST_TIMEOUT_S = 5.0
MAX_RETRIES = 5            # consecutive polls that got no answer, or a 503
PENDING_WARNING_S = 60.0

# Job statuses after which nothing changes.
_FINISHED = ("SUCCESS", "FAILED", "CRASHED")
# The API's own pattern for a job id; anything else (such as "..") is not one.
_JOB_ID = re.compile(r"[A-Za-z0-9_-]{1,64}")

# The order the graph runs them in: every edge goes forward, except healing → healing.
GRAPH_NODES = (
    ("Gateway", "connectivity_guard"),
    ("Graph", "inspector"),
    ("Graph", "semantic"),
    ("Graph", "ddl"),
    ("Graph", "validation"),
    ("Graph", "execution"),
    ("Graph", "healing"),
    ("Graph", "memory"),
)

# status → symbol, label, style
_NODE_STATUS = {
    "pending": ("○", "pending", "node.pending"),
    "running": ("●", "active", "node.active"),
    "done": ("✓", "done", "node.done"),
    "error": ("✗", "error", "node.error"),
    "skipped": ("–", "skipped", "node.skipped"),
    "unfinished": ("✗", "unfinished", "node.error"),   # the worker died inside it
}


# ── Node rows ────────────────────────────────────────────────────────────────


def node_rows(job: dict) -> list[dict]:
    """One row per reported node run, plus a placeholder for each node not reported."""
    finished = job.get("status") in _FINISHED
    reported = [n for n in job.get("nodes") or [] if isinstance(n, dict)]
    order = [name for _, name in GRAPH_NODES]
    furthest = max((order.index(n["node"]) for n in reported if n.get("node") in order), default=-1)

    def row(layer: str, name: str, entry: dict | None, attempt: int, position: int) -> dict:
        if entry is None:
            status = "skipped" if finished or position < furthest else "pending"
        else:
            status = str(entry.get("status"))
            if status == "running" and finished:
                status = "unfinished"
        return {
            "layer": layer,
            "node": name,
            "status": status,
            "duration": _node_duration(entry, status),
            "detail": _detail(job, name, status, attempt, position < furthest),
        }

    rows: list[dict] = []
    for position, (layer, name) in enumerate(GRAPH_NODES):
        runs = [n for n in reported if n.get("node") == name]
        if not runs:
            rows.append(row(layer, name, None, 0, position))
        rows.extend(row(layer, name, run, i, position) for i, run in enumerate(runs, 1))
    # A node this CLI does not know is shown rather than dropped.
    rows.extend(
        row("Graph", str(n.get("node")), n, 1, len(order))
        for n in reported if n.get("node") not in order
    )
    return rows


def _parse_time(value) -> datetime | None:
    try:
        return datetime.fromisoformat(value)
    except (TypeError, ValueError):
        return None


def _node_duration(entry: dict | None, status: str) -> str:
    if status == "running":
        return "…"
    if entry is None:
        return "—"
    return fmt_duration(_parse_time(entry.get("started_at")), _parse_time(entry.get("completed_at")))


def _job_duration(job: dict) -> float | None:
    start, end = _parse_time(job.get("enqueued_at")), _parse_time(job.get("completed_at"))
    return None if start is None or end is None else max(0.0, (end - start).total_seconds())


def _detail(job: dict, name: str, status: str, attempt: int, passed: bool) -> str:
    """cli-spec.md §5 "Detail column".  Most of it comes with the result, at the end."""
    if name == "healing" and attempt:
        return f"attempt {attempt}"
    if status != "done":
        return "—"
    result = job.get("result") if isinstance(job.get("result"), dict) else {}

    def trace(key: str, kind: type = dict):
        value = result.get(key)
        return value if isinstance(value, kind) else None

    if name == "connectivity_guard":
        if job.get("terminal_status") == "DB_UNAVAILABLE":
            return "db unreachable"
        # A finished guard alone does not say yet which way it went.
        return "db ok" if passed or result else "—"
    if name == "inspector" and (report := trace("trace_inspector")) is not None:
        # The report has an item for every key of the payload, unchanged columns included.
        count = sum(i.get("drift_type") != "NO_DRIFT" for i in report.get("drift_items") or [])
        return "no drift" if not count else f"{count} drift item{'s' if count > 1 else ''}"
    if name == "semantic" and (context := trace("trace_semantic")) is not None:
        return (
            f"L1:{len(context.get('layer1_overrides') or {})} "
            f"RAG:{context.get('rag_examples_count', 0)}"
        )
    proposals = trace("trace_ddl", list) or []
    if name == "ddl" and result:
        if not proposals:
            return "no proposals"
        llm = "yes" if any(p.get("llm_generated") for p in proposals) else "no"
        return f"{len(proposals)} proposal{'s' if len(proposals) > 1 else ''}  llm:{llm}"
    if name == "validation" and (check := trace("trace_validation")) is not None:
        return "passed" if check.get("passed") else f"failed: {check.get('failure_stage') or '?'}"
    if name == "execution" and result:
        if any(p.get("requires_human_review") for p in proposals):
            return "held for review, not run"
        execution = trace("trace_execution") or {}
        error = execution.get("error") or {}
        if str(error.get("message", "")).startswith("DDL"):
            return "DDL failed"
        if error or any(n.get("node") == "healing" for n in job.get("nodes") or []):
            return "INSERT failed"
        if execution:
            return "DDL+INSERT ok" if proposals else "INSERT ok"
    if name == "memory" and (memory := trace("trace_memory")) is not None:
        return "written" if memory.get("memory_written") else "not written"
    return "—"


# ── Panel ────────────────────────────────────────────────────────────────────


def _final_line(job: dict) -> Text:
    terminal = job.get("terminal_status")
    reason = plain(job.get("terminal_reason") or "")
    tail = f" — {reason}" if reason else ""
    if terminal == "SUCCESS":
        duration = _job_duration(job)
        return Text("✓ Complete" + (f" in {duration:.1f}s" if duration is not None else ""), "success")
    if terminal == "DLQ":
        return Text("✗ Dead-letter queue" + tail, "error")
    if terminal == "PENDING_REVIEW":
        return Text("⚠ Pending review" + tail, "warning")
    if terminal == "DB_UNAVAILABLE":
        return Text("✗ DB unreachable" + tail, "error")
    if job.get("status") == "CRASHED":
        return Text("✗ Crashed" + tail, "error")
    return Text(f"? {plain(job.get('status'))}" + tail, "muted")


def _status_mark(status: str) -> tuple[str, str, str]:
    return _NODE_STATUS.get(status, ("?", plain(status), "muted"))


def _node_table(rows: list[dict]) -> Table:
    table = Table(box=None, padding=(0, 1), header_style="bold")
    table.add_column("Layer", style="muted", no_wrap=True)
    table.add_column("Node", no_wrap=True)
    table.add_column("Status", no_wrap=True)
    table.add_column("Duration", style="muted", no_wrap=True)
    table.add_column("Detail", style="muted", overflow="fold")
    for r in rows:
        symbol, label, style = _status_mark(r["status"])
        table.add_row(
            r["layer"], Text(plain(r["node"])), Text(f"{symbol} {label}", style),
            r["duration"], Text(plain(r["detail"])),
        )
    return table


def _node_lines(rows: list[dict]) -> list:
    """Under 80 columns: status, node and duration on a line, the detail below it."""
    lines: list = []
    for r in rows:
        symbol, label, style = _status_mark(r["status"])
        lines.append(Text.assemble(
            (f"{symbol} {label:<10}", style), "  ", f"{plain(r['node']):<18}", "  ",
            (r["duration"], "muted"),
        ))
        if r["detail"] != "—":
            lines.append(Padding(Text(plain(r["detail"]), "muted"), (0, 0, 0, 4)))
    return lines


def render_panel(job_id: str, job: dict, elapsed: float, notices: list[str]) -> Panel:
    finished = job.get("status") in _FINISHED
    if finished and (duration := _job_duration(job)) is not None:
        elapsed = duration
    state = (job.get("terminal_status") if finished else None) or job.get("status")

    narrow = should_use_vertical()
    title = Text("DriftEngine Pipeline", "bold")
    job_field = Text.assemble("job: ", (job_id, "cyan"))
    table_field = Text.assemble("table: ", (plain(job.get("target_table") or "—"), "cyan"))
    source_field = Text.assemble("source: ", (plain(job.get("source_id") or "—"), "cyan"))
    elapsed_field = Text.assemble("elapsed: ", (f"{elapsed:.1f}s", "muted"))
    status_field = Text.assemble("status: ", status_text(plain(state)))
    attempt = (
        Text(f"attempt {job['attempt']} of {job.get('max_attempts', '?')}")
        if job.get("attempt")
        else None
    )
    header = [
        [title, job_field],
        [table_field, source_field],
        [elapsed_field, status_field] + ([attempt] if attempt else []),
    ]
    if narrow:
        parts: list = [field for line in header for field in line]
    else:
        parts = [Text("  │  ").join(line) for line in header]
    parts.append(Text(""))

    # A finished job without nodes says nothing about which ran (its progress
    # expired, or the worker never reached the graph): all "skipped" would be a claim.
    if finished and not job.get("nodes"):
        parts.append(Text("No node progress is recorded for this job.", "muted"))
    elif narrow:
        parts.extend(_node_lines(node_rows(job)))
    else:
        parts.append(_node_table(node_rows(job)))

    if finished:
        parts += [Text(""), _final_line(job)]
    if notices:
        parts.append(Text(""))
        parts.extend(Text(notice, "warning") for notice in notices)
    return Panel(Group(*parts), border_style="dim", padding=(0, 1))


# ── Polling ──────────────────────────────────────────────────────────────────


def _wants_panel(json_out: bool) -> bool:
    """A live panel only for a person: not for --json, --quiet, a pipe or a dumb terminal."""
    return (
        not json_out
        and not is_quiet()
        and sys.stdout.isatty()
        and console.is_terminal
        and not console.is_dumb_terminal
    )


async def _fetch(client: httpx.AsyncClient, job_id: str) -> tuple[Optional[dict], str]:
    """(job, "") — or (None, why) for a failure worth another try.  Others raise."""
    url = f"{system.API_BASE_URL}/jobs/{quote(job_id, safe='')}"
    try:
        resp = await client.get(url)
    except httpx.ConnectError:
        return None, "connection refused or unreachable"
    except httpx.TimeoutException:
        return None, f"no answer within {REQUEST_TIMEOUT_S:g}s"
    except httpx.TransportError as exc:
        return None, str(exc) or exc.__class__.__name__
    if resp.status_code == 503:
        return None, f"HTTP 503: {json_object(resp).get('detail', 'unavailable')}"
    if resp.status_code == 404:
        raise CliError(
            f"Job not found: {job_id}\n"
            "  The full id is needed; `driftengine jobs list --json` shows them."
        )
    if resp.status_code != 200:
        raise CliError(http_error(resp, job_id))
    job = json_object(resp)
    if "status" not in job:
        raise CliError(f"Unexpected response from the API: not a job.\n  {check_hint(job_id)}")
    return job, ""


def check_timeout(timeout: Optional[float]) -> None:
    """Refuse a --timeout that is not a number of seconds above 0."""
    if timeout is not None and not (timeout > 0 and math.isfinite(timeout)):
        raise CliError("--timeout must be a number of seconds above 0.")


async def watch_panel(
    job_id: str,
    *,
    table: Optional[str] = None,
    json_out: bool = False,
    timeout: Optional[float] = None,
) -> str:
    """Follow *job_id* until it finishes and return its terminal status.

    With a panel, the frozen panel is the result.  Otherwise only the final
    result is printed (*table* is its fallback if the job names none).

    Raises CliError for an unknown job, for an API that stays unreachable, for a
    job that crashed without an outcome (as /ingest/sync answers 500), and when
    *timeout* seconds pass before the job finishes.
    """
    check_timeout(timeout)
    if not _JOB_ID.fullmatch(job_id):
        raise CliError(f"Job not found: {job_id}")

    show = _wants_panel(json_out)
    started = time.monotonic()
    live: Optional[Live] = None
    job: Optional[dict] = None
    failures = 0
    pending_since: Optional[float] = None
    pending_attempt = None
    warned = False
    try:
        async with httpx.AsyncClient(timeout=REQUEST_TIMEOUT_S) as client:
            async with asyncio.timeout(timeout):
                while True:
                    latest, problem = await _fetch(client, job_id)
                    now = time.monotonic()
                    if latest is None:
                        failures += 1
                        if failures > MAX_RETRIES:
                            verb = "Could not reach" if job is None else "Lost contact with"
                            raise CliError(
                                f"{verb} the API at {system.API_BASE_URL.removeprefix('http://')}: "
                                f"{problem}.\n  The job is not affected.\n  {check_hint(job_id)}"
                            )
                    else:
                        job, failures = latest, 0
                        if job["status"] != "PENDING":
                            pending_since = None
                        elif pending_since is None or job.get("attempt") != pending_attempt:
                            pending_since, pending_attempt = now, job.get("attempt")

                    stuck = None
                    if pending_since is not None and now - pending_since >= PENDING_WARNING_S:
                        stuck = (
                            f"Still PENDING after {PENDING_WARNING_S:g}s: the worker may not be "
                            "running (python -m app.workers.worker_manager)."
                        )
                        if not show and not warned and not is_quiet():
                            # stderr: stdout holds only the result.
                            err_console.print(stuck, style="yellow", markup=False, soft_wrap=True)
                            warned = True

                    if show and job is not None:
                        notices = []
                        if job["status"] == "PENDING" and (job.get("attempt") or 1) > 1:
                            notices.append("The database was unreachable; waiting to retry.")
                        if stuck:
                            notices.append(stuck)
                        if failures:
                            notices.append(f"No update ({plain(problem)}); retry {failures}/{MAX_RETRIES}.")
                        panel = render_panel(job_id, job, now - started, notices)
                        if live is None:
                            live = Live(panel, console=console, auto_refresh=False)
                            live.start(refresh=True)
                        else:
                            live.update(panel, refresh=True)

                    if failures == 0 and job["status"] in _FINISHED:
                        break
                    await asyncio.sleep(POLL_INTERVAL_S)
    except TimeoutError:
        raise CliError(
            f"Stopped watching after {timeout:g}s (--timeout). The job is not affected.\n"
            f"  {check_hint(job_id)}"
        ) from None
    finally:
        if live is not None:
            live.stop()

    terminal = job.get("terminal_status")
    if job["status"] == "CRASHED" and terminal != "DB_UNAVAILABLE":
        reason = plain(job.get("terminal_reason") or "no reason recorded")
        raise CliError(f"Job crashed: {reason}\n  {check_hint(job_id)}")
    terminal = terminal or "UNKNOWN"
    if not show:
        duration = _job_duration(job)
        print_result(
            json_out,
            job_id=job_id,
            table=job.get("target_table") or table or "—",
            terminal=terminal,
            reason=job.get("terminal_reason"),
            duration_s=time.monotonic() - started if duration is None else duration,
        )
    return terminal

"""
tests/test_cli_watch.py
───────────────────────
CLI Phase 4: the live watch panel (`ingest send --watch`, `jobs track`).

A stub server on a free local port answers GET /jobs/{id} from a script, one
response per poll, so every panel state is reached on purpose.  No database,
Redis, worker or running API is needed.  The Ctrl+C tests run the CLI in a
subprocess and send it a real SIGINT.
"""
import json
import signal
import subprocess
import sys
import threading
import time
import types
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

import pytest
from typer.testing import CliRunner

from app.cli import output
from app.cli.commands import system as system_cmd
from app.cli.main import app
from app.cli.tui import watch

runner = CliRunner(mix_stderr=False)

REPO_ROOT = Path(__file__).resolve().parent.parent
FIXTURE = REPO_ROOT / "tests" / "fixtures" / "payload.json"
JOB_ID = "3f2b9c1e-8a47-4d52-9e10-5b6c7d8e9f01"
NAMES = [name for _, name in watch.GRAPH_NODES]
T0 = "2026-12-28T10:00:00+00:00"


def at(seconds: float) -> str:
    return f"2026-12-28T10:00:{seconds:06.3f}+00:00"


def node(name: str, status: str = "done", start: float = 0.0, end: float | None = 0.1) -> dict:
    return {
        "node": name,
        "status": status,
        "started_at": at(start),
        "completed_at": None if status == "running" else at(end),
    }


def job(status: str = "RUNNING", terminal: str | None = None, nodes=(), **extra) -> dict:
    finished = status in ("SUCCESS", "FAILED", "CRASHED")
    return {
        "id": JOB_ID, "source_id": "default", "target_table": "orders",
        "status": status, "terminal_status": terminal, "terminal_reason": None,
        "enqueued_at": T0, "started_at": None if status == "PENDING" else T0,
        "completed_at": at(5.1) if finished else None, "worker_id": "worker-0",
        "attempt": 1, "max_attempts": 3, "current_node": None,
        "nodes": list(nodes), "result": None,
    } | extra


def success(**extra) -> dict:
    return job("SUCCESS", "SUCCESS", [node(n) for n in ("connectivity_guard", "inspector", "execution", "memory")],
               **({"terminal_reason": "Inserted row id=1"} | extra))


PENDING = job("PENDING")
UNAVAILABLE = (503, {"detail": "Job state is unavailable."}, {"Retry-After": "5"})
DROP = "drop"


# ── Stub API ─────────────────────────────────────────────────────────────────


class Stub:
    """POST /ingest answers 202; each GET takes the next step of the script."""

    def __init__(self) -> None:
        self.posts: list[tuple[str, bytes]] = []
        self.gets: list[str] = []
        self.post_reply = (202, {"job_id": JOB_ID, "status": "PENDING"}, {})
        self.script: list = [success()]
        self.on_get = lambda: None
        self.asked = threading.Event()
        self.release = threading.Event()
        self.hold_post = False


@pytest.fixture
def api(monkeypatch):
    stub = Stub()

    class Handler(BaseHTTPRequestHandler):
        def _send(self, status, body, headers):
            body = body if isinstance(body, bytes) else json.dumps(body).encode()
            self.send_response(status)
            for name, value in headers.items():
                self.send_header(name, value)
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def do_POST(self):
            body = self.rfile.read(int(self.headers["Content-Length"]))
            stub.posts.append((self.path, body))
            stub.asked.set()
            if stub.hold_post:
                stub.release.wait(20)
                self.close_connection = True
                return
            self._send(*stub.post_reply)

        def do_GET(self):
            step = stub.script[min(len(stub.gets), len(stub.script) - 1)]
            stub.gets.append(self.path)
            stub.on_get()
            stub.asked.set()
            if step == DROP:
                self.close_connection = True
                return
            self._send(*(step if isinstance(step, tuple) else (200, step, {})))

        def log_message(self, *args):
            pass

    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    server.daemon_threads = True
    thread = threading.Thread(target=server.serve_forever, args=(0.02,), daemon=True)
    thread.start()
    stub.url = f"http://127.0.0.1:{server.server_port}"
    monkeypatch.setattr(system_cmd, "API_BASE_URL", stub.url)
    monkeypatch.setattr(watch, "POLL_INTERVAL_S", 0.01)
    yield stub
    stub.release.set()
    server.shutdown()
    server.server_close()
    thread.join(timeout=5)


def send(*args: str, **kwargs):
    return runner.invoke(app, ["ingest", "send", str(FIXTURE), "--watch", *args], **kwargs)


def track(*args: str):
    return runner.invoke(app, ["jobs", "track", *(args or (JOB_ID,))])


def error_of(result) -> str:
    assert result.exit_code == 1, result.output
    assert result.stdout == ""
    assert "Traceback" not in result.stderr
    assert "Error: " in result.stderr
    return result.stderr


def shown(renderable, width: int = 120) -> str:
    """*renderable* as the CLI's console prints it, at a fixed width."""
    from io import StringIO

    from rich.console import Console

    buffer = StringIO()
    console = Console(file=buffer, width=width, theme=output.THEME, force_terminal=False)
    console.print(renderable)
    return buffer.getvalue()


def rows(job_dict: dict) -> list[tuple[str, str, str]]:
    return [(r["node"], r["status"], r["detail"]) for r in watch.node_rows(job_dict)]


def statuses(job_dict: dict) -> dict[str, str]:
    return {name: status for name, status, _ in rows(job_dict)}


# ── Node rows ────────────────────────────────────────────────────────────────


class TestNodeRows:
    def test_queued_job_is_all_pending(self):
        assert statuses(PENDING) == dict.fromkeys(NAMES, "pending")

    def test_running(self):
        running = job(nodes=[node("connectivity_guard"), node("inspector", "running")])
        assert rows(running)[:3] == [
            ("connectivity_guard", "done", "db ok"),
            ("inspector", "running", "—"),
            ("semantic", "pending", "—"),
        ]
        assert [r["duration"] for r in watch.node_rows(running)][:3] == ["0.1s", "…", "—"]

    def test_a_node_the_graph_went_past_is_skipped_while_running(self):
        got = statuses(job(nodes=[node("connectivity_guard"), node("inspector"),
                                  node("execution", "running")]))
        assert (got["semantic"], got["ddl"], got["validation"]) == ("skipped",) * 3
        assert (got["healing"], got["memory"]) == ("pending", "pending")

    def test_a_finished_guard_alone_does_not_say_db_ok(self):
        assert rows(job(nodes=[node("connectivity_guard")]))[0][2] == "—"

    def test_each_healing_run_is_a_row(self):
        got = rows(job(nodes=[node("execution"), node("healing"), node("healing"),
                              node("healing", "running")]))
        assert [r for r in got if r[0] == "healing"] == [
            ("healing", "done", "attempt 1"),
            ("healing", "done", "attempt 2"),
            ("healing", "running", "attempt 3"),
        ]
        assert [name for name, _, _ in got][-4:] == ["healing", "healing", "healing", "memory"]

    def test_finished_job_skips_what_was_not_reported(self):
        got = statuses(success())
        assert got["memory"] == "done" and got["healing"] == "skipped"

    def test_retried_job_is_pending_with_no_nodes(self):
        assert statuses(job("PENDING", attempt=2)) == dict.fromkeys(NAMES, "pending")

    def test_node_left_running_by_a_dead_worker(self):
        got = statuses(job("CRASHED", nodes=[node("connectivity_guard"), node("ddl", "running")]))
        assert got["ddl"] == "unfinished" and got["memory"] == "skipped"

    def test_unknown_node_is_not_dropped(self):
        assert rows(job(nodes=[node("audit")]))[-1][:2] == ("audit", "done")

    @pytest.mark.parametrize("name, result, detail", [
        ("inspector", {"trace_inspector": {"drift_items": []}}, "no drift"),
        ("inspector", {"trace_inspector": {"drift_items": [{"drift_type": "NO_DRIFT"}] * 2}},
         "no drift"),
        ("inspector", {"trace_inspector": {"drift_items": [
            {"drift_type": "NO_DRIFT"}, {"drift_type": "NEW_SCALAR"}]}}, "1 drift item"),
        ("inspector", {"trace_inspector": {"drift_items": [
            {"drift_type": "NEW_SCALAR"}, {"drift_type": "TYPE_CONFLICT"}]}}, "2 drift items"),
        ("semantic", {"trace_semantic": {"layer1_overrides": {"a": 1}, "rag_examples_count": 3}},
         "L1:1 RAG:3"),
        ("ddl", {"trace_ddl": [{"llm_generated": False}, {"llm_generated": True}]},
         "2 proposals  llm:yes"),
        ("ddl", {"trace_ddl": None}, "no proposals"),
        ("validation", {"trace_validation": {"passed": True}}, "passed"),
        ("validation", {"trace_validation": {"passed": False, "failure_stage": "SYNTAX"}},
         "failed: SYNTAX"),
        ("execution", {"trace_execution": {"error": None}}, "INSERT ok"),
        ("execution", {"trace_execution": {"error": None}, "trace_ddl": [{}]}, "DDL+INSERT ok"),
        ("execution", {"trace_execution": {"error": {"message": "nope"}}}, "INSERT failed"),
        ("execution", {"trace_execution": {"error": {"message": "DDL execution failed: x"}}},
         "DDL failed"),
        ("execution", {"trace_ddl": [{"requires_human_review": True}]},
         "held for review, not run"),
        ("memory", {"trace_memory": {"memory_written": True}}, "written"),
        ("memory", {"trace_memory": {"memory_written": False}}, "not written"),
        ("memory", {}, "—"),
    ])
    def test_detail(self, name, result, detail):
        finished = success(result={"status": "ok"} | result) | {"nodes": [node(name)]}
        assert next(r[2] for r in rows(finished) if r[0] == name) == detail

    def test_insert_that_needed_healing_is_not_reported_ok(self):
        finished = success(result={"trace_execution": {"error": None}}) | {
            "nodes": [node("execution"), node("healing")]}
        assert next(r[2] for r in rows(finished) if r[0] == "execution") == "INSERT failed"

    def test_unreachable_database(self):
        finished = job("CRASHED", "DB_UNAVAILABLE", [node("connectivity_guard")])
        assert rows(finished)[0][2] == "db unreachable"


# ── Panel ────────────────────────────────────────────────────────────────────


class TestPanel:
    def panel(self, job_dict, elapsed=2.0, notices=()):
        return shown(watch.render_panel(JOB_ID, job_dict, elapsed, list(notices)))

    def test_header(self):
        text = self.panel(job())
        for part in ("DriftEngine Pipeline", JOB_ID, "table: orders", "source: default",
                     "elapsed: 2.0s", "status: RUNNING", "attempt 1 of 3"):
            assert part in text

    def test_attempt_of_max(self):
        assert "attempt 2 of 3" in self.panel(job("PENDING", attempt=2))

    def test_no_attempt_once_redis_has_expired(self):
        assert "attempt" not in self.panel(success(attempt=None))

    def test_finished_job_shows_its_own_duration(self):
        assert "elapsed: 5.1s" in self.panel(success(), elapsed=99.0)

    @pytest.mark.parametrize("status, terminal, line", [
        ("SUCCESS", "SUCCESS", "✓ Complete in 5.1s"),
        ("FAILED", "DLQ", "✗ Dead-letter queue — why"),
        ("FAILED", "PENDING_REVIEW", "⚠ Pending review — why"),
        ("CRASHED", "DB_UNAVAILABLE", "✗ DB unreachable — why"),
        ("CRASHED", None, "✗ Crashed — why"),
    ])
    def test_final_line(self, status, terminal, line):
        text = self.panel(job(status, terminal, [node("memory")], terminal_reason="why"))
        assert line in text
        assert f"status: {terminal or status}" in text

    def test_no_nodes_recorded(self):
        text = self.panel(success() | {"nodes": []})
        assert "No node progress is recorded" in text and "skipped" not in text

    def test_text_from_the_api_is_literal(self):
        nasty = "[bold]x[/bold] a[/b] :smile:\x1b[2J\nnext"
        text = self.panel(job("FAILED", "DLQ", [node("[red]n")], terminal_reason=nasty,
                              target_table="[red]t", source_id="s[/x]"))
        assert "[bold]x[/bold] a[/b] :smile:?[2J next" in text
        assert "[red]t" in text and "s[/x]" in text and "[red]n" in text
        assert "\x1b" not in text

    @pytest.mark.parametrize("width", [60, 79])
    def test_narrow_terminal(self, monkeypatch, width):
        monkeypatch.setenv("COLUMNS", str(width))
        data = success(result={"trace_inspector": {"drift_items": [{"drift_type": "ADDITIVE"}]}},
                       terminal_reason="reason " * 20)
        out = shown(watch.render_panel(JOB_ID, data, 1.0, ["notice " * 20]), width=width)
        lines = [line.strip("│ ") for line in out.splitlines()]
        assert max(len(line) for line in out.splitlines()) <= width
        for field in (f"job: {JOB_ID}", "table: orders", "source: default", "status: SUCCESS",
                      "attempt 1 of 3"):
            assert field in lines
        for name in NAMES:          # each node on one line, with its status and duration
            assert sum(name in line.split() for line in lines) == 1, out
        assert "1 drift item" in lines and "db ok" in lines

    def test_80_columns_keeps_the_table(self, monkeypatch):
        monkeypatch.setenv("COLUMNS", "80")
        out = shown(watch.render_panel(JOB_ID, success(), 1.0, []), width=80)
        header = next(line for line in out.splitlines() if "Layer" in line)
        assert "Node" in header and "Detail" in header


# ── When a panel is drawn ────────────────────────────────────────────────────


def _stdout(monkeypatch, tty: bool) -> None:
    # The module's own `sys`: pytest's capture replaces sys.stdout between phases.
    stdout = types.SimpleNamespace(isatty=lambda: tty)
    monkeypatch.setattr(watch, "sys", types.SimpleNamespace(stdout=stdout))


class TestWantsPanel:
    @pytest.fixture
    def terminal(self, monkeypatch):
        fake = types.SimpleNamespace(is_terminal=True, is_dumb_terminal=False)
        monkeypatch.setattr(watch, "console", fake)
        monkeypatch.setattr(watch, "is_quiet", lambda: False)
        _stdout(monkeypatch, True)
        return fake

    def test_on_a_terminal(self, terminal):
        assert watch._wants_panel(False) and not watch._wants_panel(True)

    def test_not_when_quiet(self, terminal, monkeypatch):
        monkeypatch.setattr(watch, "is_quiet", lambda: True)
        assert not watch._wants_panel(False)

    def test_not_into_a_pipe_even_if_colour_is_forced(self, terminal, monkeypatch):
        _stdout(monkeypatch, False)
        assert not watch._wants_panel(False)

    def test_not_on_a_dumb_terminal(self, terminal):
        terminal.is_dumb_terminal = True
        assert not watch._wants_panel(False)


@pytest.fixture
def frames(monkeypatch):
    """Turn the live panel on and keep the text of every frame."""
    seen: list[str] = []
    real = watch.render_panel

    def keep(*args):
        panel = real(*args)
        seen.append(shown(panel))
        return panel

    monkeypatch.setattr(watch, "_wants_panel", lambda json_out: True)
    monkeypatch.setattr(watch, "render_panel", keep)
    return seen


class TestLive:
    def test_follows_the_job_to_the_end(self, api, frames):
        api.script = [
            PENDING,
            job(nodes=[node("connectivity_guard"), node("inspector", "running")]),
            success(),
        ]
        result = send()
        assert result.exit_code == 0, result.output
        assert ["status: PENDING", "status: RUNNING", "status: SUCCESS"] == [
            next(s for s in ("status: PENDING", "status: RUNNING", "status: SUCCESS") if s in f)
            for f in frames]
        assert "● active" in frames[1] and "✓ Complete in 5.1s" in result.stdout
        assert "(job:" not in result.stdout          # the panel is the result

    def test_retry_returns_to_pending_with_no_nodes(self, api, frames):
        api.script = [
            job(nodes=[node("connectivity_guard", "running")]),
            job("PENDING", attempt=2),
            success(attempt=2),
        ]
        assert track().exit_code == 0
        assert "waiting to retry" in frames[1] and "attempt 2 of 3" in frames[1]
        assert "active" not in frames[1] and "done" not in frames[1]

    def test_a_503_keeps_the_last_frame_and_says_so(self, api, frames):
        api.script = [job(), UNAVAILABLE, success()]
        assert track().exit_code == 0
        assert "retry 1/5" in frames[1] and "status: RUNNING" in frames[1]
        assert "retry" not in frames[2]

    def test_crashed_job_shows_the_panel_and_fails(self, api, frames):
        api.script = [job("CRASHED", nodes=[node("ddl", "error")], terminal_reason="boom")]
        result = track()
        assert result.exit_code == 1
        assert "✗ Crashed — boom" in result.stdout and "Job crashed: boom" in result.stderr


# ── The requests ─────────────────────────────────────────────────────────────


class TestSendAndPoll:
    def test_posts_to_ingest_then_polls_the_job(self, api):
        api.script = [PENDING, job(), success()]
        assert send().exit_code == 0
        assert api.posts == [("/ingest", FIXTURE.read_bytes())]
        assert api.gets == [f"/jobs/{JOB_ID}"] * 3

    def test_track_only_reads(self, api):
        assert track().exit_code == 0
        assert api.posts == [] and api.gets == [f"/jobs/{JOB_ID}"]

    def test_without_watch_nothing_changes(self, api):
        api.post_reply = (200, {"terminal_status": "SUCCESS", "table": "orders"}, {})
        assert runner.invoke(app, ["ingest", "send", str(FIXTURE)]).exit_code == 0
        assert [path for path, _ in api.posts] == ["/ingest/sync"] and api.gets == []


class TestPipedOutput:
    """CliRunner's stdout is not a terminal: only the final result is printed."""

    def test_one_line(self, api):
        api.script = [PENDING, job(), success()]
        result = send()
        assert result.stdout.split() == [
            "✓", "SUCCESS", "orders", "5.1s", "(job:", f"{JOB_ID})", "Inserted", "row", "id=1"]
        assert result.stderr == ""

    def test_json(self, api):
        result = send("--json")
        assert json.loads(result.stdout) == {
            "job_id": JOB_ID, "table": "orders", "terminal_status": "SUCCESS",
            "terminal_reason": "Inserted row id=1", "duration_s": 5.1}
        assert "Pipeline" not in result.stdout

    def test_track_json(self, api):
        result = track(JOB_ID, "--json")
        assert result.exit_code == 0 and json.loads(result.stdout)["job_id"] == JOB_ID

    def test_quiet(self, api):
        assert (send("--quiet").output, track(JOB_ID, "-q").output) == ("", "")

    def test_reason_is_literal(self, api):
        api.script = [job("FAILED", "DLQ", terminal_reason="a[/b]\x1b[2J\n[red]x")]
        assert "a[/b]?[2J [red]x" in send().stdout


class TestExitCodes:
    """`--watch` exits as plain `ingest send` does: 0 only for SUCCESS."""

    @pytest.mark.parametrize("run", [send, track], ids=["send", "track"])
    @pytest.mark.parametrize("status, terminal, code", [
        ("SUCCESS", "SUCCESS", 0),
        ("FAILED", "DLQ", 1),
        ("FAILED", "PENDING_REVIEW", 1),
        ("CRASHED", "DB_UNAVAILABLE", 1),
        ("FAILED", None, 1),
    ])
    def test_outcome(self, api, run, status, terminal, code):
        api.script = [job(status, terminal, terminal_reason="why")]
        result = run()
        assert result.exit_code == code, result.output
        assert (terminal or "UNKNOWN") in result.stdout

    @pytest.mark.parametrize("args", [(), ("--json",)])
    def test_crashed_without_an_outcome_is_an_error(self, api, args):
        api.script = [job("CRASHED", terminal_reason="CRASHED: boom")]
        result = send(*args)
        assert (result.exit_code, result.stdout) == (1, "")
        assert "Job crashed: CRASHED: boom" in result.stderr and JOB_ID in result.stderr


class TestSubmitErrors:
    @pytest.mark.parametrize("status, detail", [
        (422, "Duplicate key 'a'"), (429, "Rate limit exceeded"), (500, "boom")])
    def test_refused_submission_is_not_polled(self, api, status, detail):
        api.post_reply = (status, {"detail": detail}, {})
        assert f"HTTP {status}: {detail}" in error_of(send())
        assert api.gets == []

    def test_503_names_the_job_and_is_not_retried(self, api):
        api.post_reply = (503, {"detail": "queue down", "job_id": JOB_ID}, {"Retry-After": "5"})
        message = error_of(send())
        assert "queue down" in message and f"jobs inspect {JOB_ID}" in message
        assert len(api.posts) == 1 and api.gets == []

    def test_202_without_a_job_id(self, api):
        api.post_reply = (202, {}, {})
        assert "no job_id" in error_of(send())

    def test_server_not_running(self, monkeypatch):
        monkeypatch.setattr(system_cmd, "API_BASE_URL", "http://localhost:1")
        assert "FastAPI server not reachable at localhost:1." in error_of(send())


# ── Polling failures ─────────────────────────────────────────────────────────


class TestPolling:
    def test_404_ends_the_watch(self, api):
        api.script = [(404, {"detail": "Job not found"}, {}), success()]
        assert f"Job not found: {JOB_ID}" in error_of(track())
        assert len(api.gets) == 1

    def test_404_after_progress_ends_the_watch(self, api):
        api.script = [job(), (404, {"detail": "Job not found"}, {}), success()]
        assert "Job not found" in error_of(send())
        assert len(api.gets) == 2

    @pytest.mark.parametrize("failure", [UNAVAILABLE, DROP], ids=["503", "dropped"])
    def test_retries(self, api, failure):
        api.script = [failure] * watch.MAX_RETRIES + [success()]
        result = send()
        assert result.exit_code == 0, result.output
        assert result.stderr == ""

    def test_the_count_starts_again_after_an_answer(self, api):
        burst = [UNAVAILABLE] * watch.MAX_RETRIES
        api.script = burst + [job()] + burst + [success()]
        assert track().exit_code == 0

    @pytest.mark.parametrize("failure, why", [
        (UNAVAILABLE, "HTTP 503: Job state is unavailable."), (DROP, "disconnected")])
    def test_gives_up(self, api, failure, why):
        api.script = [job(), failure]
        message = error_of(send())
        assert "Lost contact with the API" in message and why in message
        assert f"jobs inspect {JOB_ID}" in message
        assert len(api.gets) == 1 + watch.MAX_RETRIES + 1

    def test_api_not_running(self, monkeypatch):
        monkeypatch.setattr(system_cmd, "API_BASE_URL", "http://localhost:1")
        monkeypatch.setattr(watch, "POLL_INTERVAL_S", 0.01)
        message = error_of(track())
        assert "Could not reach the API at localhost:1" in message and JOB_ID in message

    @pytest.mark.parametrize("reply, needle", [
        ((500, {"detail": "boom"}, {}), "HTTP 500: boom"),
        ((200, b"<html>", {}), "not a job"),
    ])
    def test_other_answers_are_not_retried(self, api, reply, needle):
        api.script = [reply, success()]
        message = error_of(track())
        assert needle in message and JOB_ID in message
        assert len(api.gets) == 1

    @pytest.mark.parametrize("bad", ["..", "a/b", "a b", "x" * 65, "a[/b]"])
    def test_a_job_id_the_api_cannot_have_is_not_requested(self, api, bad):
        assert "Job not found" in error_of(track(bad))
        assert api.gets == []


# ── Still PENDING ────────────────────────────────────────────────────────────


@pytest.fixture
def clock(api, monkeypatch):
    """The watcher's clock moves 25 s with every poll."""
    now = [0.0]
    monkeypatch.setattr(watch, "time", types.SimpleNamespace(monotonic=lambda: now[0]))
    api.on_get = lambda: now.__setitem__(0, now[0] + 25.0)


WARNING = "the worker may not be running"


class TestStillPending:
    def test_warns_once_on_stderr_and_keeps_watching(self, api, clock):
        api.script = [PENDING] * 6 + [success()]
        result = send("--json")
        assert result.exit_code == 0, result.output
        assert result.stderr.count(WARNING) == 1 and "60s" in result.stderr
        assert json.loads(result.stdout)["terminal_status"] == "SUCCESS"

    def test_not_before_a_minute(self, api, clock):
        api.script = [PENDING] * 3 + [success()]      # first seen at 25 s, last at 75 s
        assert track().stderr == ""

    def test_starts_again_when_the_job_moves(self, api, clock):
        retry = job("PENDING", attempt=2)
        api.script = [PENDING] * 3 + [job()] + [retry] * 3 + [success()]
        assert track().stderr == ""

    def test_starts_again_on_a_new_attempt(self, api, clock):
        api.script = [PENDING] * 3 + [job("PENDING", attempt=2)] * 3 + [success()]
        assert track().stderr == ""

    def test_in_the_panel(self, api, clock, frames):
        api.script = [PENDING] * 4 + [success()]
        assert track().exit_code == 0
        assert [WARNING in f for f in frames] == [False, False, False, True, False]

    def test_quiet(self, api, clock):
        api.script = [PENDING] * 6 + [success()]
        assert track(JOB_ID, "-q").output == ""


# ── Ctrl+C ───────────────────────────────────────────────────────────────────

_CLI = """
import signal, sys
signal.signal(signal.SIGINT, signal.default_int_handler)
from app.cli.commands import ingest, system
from app.cli.tui import watch
from app.cli.main import app
system.API_BASE_URL = sys.argv.pop(1)
watch.POLL_INTERVAL_S = 0.05
read = ingest._read_input
def announced(file):
    sys.stderr.write("reading\\n"); sys.stderr.flush()
    return read(file)
ingest._read_input = announced
app()
"""


def interrupt(url: str, *args: str, ready: threading.Event | None = None):
    """Run the CLI, send SIGINT once it is waiting, and return (code, stdout, stderr)."""
    process = subprocess.Popen(
        [sys.executable, "-c", _CLI, url, *args], cwd=REPO_ROOT,
        stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
    )
    try:
        head = ""
        if ready is None:
            head = process.stderr.readline()      # "reading": blocked on the open stdin
            assert head == "reading\n"
        else:
            assert ready.wait(30), "the CLI sent no request"
        threading.Event().wait(0.3)
        process.send_signal(signal.SIGINT)
        process.wait(timeout=15)
        return process.returncode, process.stdout.read(), process.stderr.read()
    finally:
        process.kill()
        process.communicate()


class TestCtrlC:
    def assert_names_the_job(self, code, err):
        assert code == 130, err
        assert "Traceback" not in err
        assert f"Job id: {JOB_ID}" in err and f"driftengine jobs inspect {JOB_ID}" in err

    def test_during_send_watch(self, api):
        api.script = [job()]
        polled = threading.Event()
        api.on_get = polled.set
        code, out, err = interrupt(api.url, "ingest", "send", str(FIXTURE), "-w", ready=polled)
        self.assert_names_the_job(code, err)
        assert out == ""

    def test_during_track(self, api):
        api.script = [job()]
        code, _, err = interrupt(api.url, "jobs", "track", JOB_ID, ready=api.asked)
        self.assert_names_the_job(code, err)

    def test_during_send_the_id_is_not_known(self, api):
        api.hold_post = True
        code, out, err = interrupt(api.url, "ingest", "send", str(FIXTURE), ready=api.asked)
        assert (code, out) == (130, ""), err
        assert "job id is unknown" in err and "driftengine jobs list" in err
        assert "Traceback" not in err

    def test_json_mode(self, api):
        api.script = [job()]
        code, out, err = interrupt(api.url, "jobs", "track", JOB_ID, "--json", ready=api.asked)
        assert (code, out) == (130, "")
        assert JOB_ID in json.loads(err)["error"]

    def test_while_reading_stdin_nothing_is_sent(self, api):
        code, _, err = interrupt(api.url, "ingest", "send", "-", "-t", "orders")
        assert code == 130, err
        assert "nothing was sent" in err and api.posts == []


# ── --timeout ────────────────────────────────────────────────────────────────


def assert_timed_out(result) -> None:
    message = result.stderr
    assert result.exit_code == 1, result.output
    assert "Stopped watching after" in message and "The job is not affected." in message
    assert f"Job id: {JOB_ID}" in message
    assert f"driftengine jobs inspect {JOB_ID}" in message
    assert "Traceback" not in message


class TestTimeout:
    @pytest.mark.parametrize("run", [send, lambda *a: track(JOB_ID, *a)], ids=["send", "track"])
    def test_expires(self, api, run):
        api.script = [job()]
        result = run("--timeout", "0.2")
        assert_timed_out(result)
        assert result.stdout == ""
        assert len(api.posts) <= 1          # nothing but the submission is written

    def test_json(self, api):
        api.script = [job()]
        result = track(JOB_ID, "--json", "--timeout", "0.2")
        assert result.exit_code == 1 and result.stdout == ""
        assert JOB_ID in json.loads(result.stderr)["error"]

    def test_quiet_does_not_hide_it(self, api):
        api.script = [job()]
        assert_timed_out(track(JOB_ID, "--quiet", "--timeout", "0.2"))

    def test_the_panel_stays(self, api, frames):
        api.script = [job()]
        result = track(JOB_ID, "--timeout", "0.2")
        assert_timed_out(result)
        assert "status: RUNNING" in result.stdout

    def test_cuts_a_slow_request_short(self, api):
        api.script = [job()]
        api.on_get = lambda: api.release.wait(20)
        started = time.monotonic()
        assert_timed_out(track(JOB_ID, "--timeout", "0.3"))
        assert time.monotonic() - started < watch.REQUEST_TIMEOUT_S

    def test_a_job_that_finishes_in_time(self, api):
        api.script = [job(), success()]
        assert track(JOB_ID, "--timeout", "30").exit_code == 0

    def test_off_by_default(self, api):
        api.script = [job()] * 30 + [success()]
        assert track().exit_code == 0

    def test_without_watch_nothing_is_sent(self, api):
        result = runner.invoke(app, ["ingest", "send", str(FIXTURE), "--timeout", "5"])
        assert "--timeout only applies with --watch" in error_of(result)
        assert api.posts == [] and api.gets == []

    @pytest.mark.parametrize("value", ["0", "-1", "nan", "inf"])
    @pytest.mark.parametrize("run", [send, lambda *a: track(JOB_ID, *a)], ids=["send", "track"])
    def test_not_a_positive_number(self, api, run, value):
        assert "above 0" in error_of(run("--timeout", value))
        assert api.posts == [] and api.gets == []

"""
tests/test_cli_write.py
───────────────────────
CLI Phase 5: `migrations approve | reject` and `dlq resolve`.

A stub server on a free local port answers the PATCH and records what was sent.
The rows the commands read are seeded into etl_test and removed on teardown; the
CLI's read-only pool is pointed there.  No running API or worker is needed.  The
Ctrl+C tests run the CLI in a subprocess, with a pseudo-terminal as stdin, and
send it a real SIGINT.
"""
import json
import os
import pty
import select
import signal
import subprocess
import sys
import threading
import time
import uuid
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

import psycopg
import pytest
from typer.testing import CliRunner

from app.cli import db as cli_db_module
from app.cli import writes
from app.cli.commands import system as system_cmd
from app.cli.main import app
from app.config import settings
from tests.conftest import TEST_DSN

runner = CliRunner(mix_stderr=False)

REPO_ROOT = Path(__file__).resolve().parent.parent
CLOSED_PORT_URL = "http://localhost:1"
HOLD, DROP = "hold", "drop"


# ── Stub API ─────────────────────────────────────────────────────────────────


class Stub:
    def __init__(self) -> None:
        self.requests: list[tuple[str, str, dict]] = []
        self.reply = None  # (status, body), HOLD or DROP; None → 200 echoing the request
        self.asked = threading.Event()
        self.release = threading.Event()

    def default_reply(self, path: str, body: dict) -> tuple[int, dict]:
        row_id = int(path.split("/")[-2])
        if "/dlq/" in path:
            return 200, {"id": row_id, "resolved": True}
        approve = body["action"] == "approve"
        return 200, {
            "id": row_id,
            "status": "APPLIED" if approve else "ROLLED_BACK",
            "reviewed_by": body["reviewer_name"],
            "executed": approve,
        }


@pytest.fixture(autouse=True)
def api(monkeypatch):
    stub = Stub()

    class Handler(BaseHTTPRequestHandler):
        def do_PATCH(self):
            body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
            stub.requests.append(("PATCH", self.path, body))
            stub.asked.set()
            if stub.reply == HOLD:
                stub.release.wait(20)
            if stub.reply in (HOLD, DROP):
                self.close_connection = True
                return
            status, answer = stub.reply or stub.default_reply(self.path, body)
            raw = answer if isinstance(answer, bytes) else json.dumps(answer).encode()
            self.send_response(status)
            self.send_header("Content-Length", str(len(raw)))
            self.end_headers()
            self.wfile.write(raw)

        def log_message(self, *args):
            pass

    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    server.daemon_threads = True
    thread = threading.Thread(target=server.serve_forever, args=(0.02,), daemon=True)
    thread.start()
    stub.url = f"http://127.0.0.1:{server.server_port}"
    monkeypatch.setattr(system_cmd, "API_BASE_URL", stub.url)
    yield stub
    stub.release.set()
    server.shutdown()
    server.server_close()
    thread.join(timeout=5)


# ── Rows ─────────────────────────────────────────────────────────────────────


@pytest.fixture(autouse=True)
def cli_db(monkeypatch):
    """Point the CLI's read-only pool at the test database; fresh pool per test."""
    monkeypatch.setattr(settings, "replica_postgres_dsn", TEST_DSN)
    monkeypatch.setenv("COLUMNS", "200")
    cli_db_module._cli_pool = None
    yield
    cli_db_module._cli_pool = None


@pytest.fixture(scope="module")
def rows():
    table = f"cli_w_{uuid.uuid4().hex[:8]}"
    long_ddl = f'ALTER TABLE "{table}" ALTER COLUMN amount TYPE NUMERIC(20,6) USING amount::NUMERIC ' \
               f'/* {"x" * 200} */ -- END_OF_DDL'
    ids: dict = {"table": table, "long_ddl": long_ddl}

    conn = psycopg.connect(TEST_DSN, autocommit=True)
    try:
        conn.execute("ALTER TABLE schema_migration_log ADD COLUMN IF NOT EXISTS column_name TEXT")
        for key, status, column, ddl in (
            ("proposal", "PENDING_REVIEW", "amount", long_ddl),
            ("old", "PENDING_REVIEW", None, f'ALTER TABLE "{table}" ADD COLUMN extra TEXT'),
            ("applied", "APPLIED", "amount", "SELECT 1"),
            ("rolled_back", "ROLLED_BACK", None, "SELECT 1"),
        ):
            ids[key] = conn.execute(
                "INSERT INTO schema_migration_log "
                "(table_name, column_name, ddl_statement, drift_type, status) "
                "VALUES (%s, %s, %s, 'LLM_GENERATED', %s) RETURNING id",
                (table, column, ddl, status),
            ).fetchone()[0]
        for key, resolved in (("open", False), ("resolved", True)):
            ids[key] = conn.execute(
                "INSERT INTO dlq_ingestion_failures "
                "(target_table, raw_payload, failure_reason, pg_error_message, resolved) "
                "VALUES (%s, '{}', 'TYPE_CONFLICT', %s, %s) RETURNING id",
                (table, 'bad value [/b] "a\x1b[2J"\nsecond line', resolved),
            ).fetchone()[0]
        yield ids
    finally:
        conn.execute("DELETE FROM schema_migration_log WHERE table_name = %s", (table,))
        conn.execute("DELETE FROM dlq_ingestion_failures WHERE target_table = %s", (table,))
        conn.close()


@pytest.fixture
def tty(monkeypatch):
    monkeypatch.setattr(writes, "is_tty", lambda: True)


def invoke(*args, answers: str | None = None):
    return runner.invoke(app, [str(a) for a in args], input=answers)


def flat(text: str) -> str:
    return " ".join(text.split())


def error(result) -> str:
    assert result.exit_code == 1, result.output
    assert "Traceback" not in result.output
    return result.stderr


# (command, seeded row to act on)
COMMANDS = [(("migrations", "approve"), "proposal"), (("migrations", "reject"), "proposal"),
            (("dlq", "resolve"), "open")]
ALL_COMMANDS = pytest.mark.parametrize("command, key", COMMANDS, ids=["approve", "reject", "resolve"])


# ── The request ──────────────────────────────────────────────────────────────


class TestRequest:
    @pytest.mark.parametrize("action", ["approve", "reject"])
    def test_review(self, api, rows, action):
        result = invoke("migrations", action, rows["proposal"], "--reviewer", "  alice  ", "--yes")
        assert result.exit_code == 0, result.output
        assert api.requests == [(
            "PATCH", f"/dashboard/migration/{rows['proposal']}/review",
            {"action": action, "reviewer_name": "alice"},
        )]

    def test_resolve(self, api, rows):
        result = invoke("dlq", "resolve", rows["open"], "-r", "alice", "-y")
        assert result.exit_code == 0, result.output
        assert api.requests == [(
            "PATCH", f"/dashboard/dlq/{rows['open']}/resolve", {"reviewer_name": "alice"},
        )]


class TestOutput:
    def test_approve_that_ran_the_ddl(self, rows):
        out = flat(invoke("migrations", "approve", rows["proposal"], "-r", "alice", "-y").stdout)
        assert f"Migration #{rows['proposal']} approved by alice. The DDL was run." in out

    @pytest.mark.parametrize("executed", [{}, {"executed": False}, {"executed": "yes"}])
    def test_approve_that_ran_nothing(self, api, rows, executed):
        api.reply = (200, {"id": rows["old"], "status": "APPLIED", "reviewed_by": "alice"} | executed)
        out = flat(invoke("migrations", "approve", rows["old"], "-r", "alice", "-y").stdout)
        assert "approved by alice. No DDL was run; only the log changed." in out

    def test_reject(self, rows):
        out = flat(invoke("migrations", "reject", rows["proposal"], "-r", "alice", "-y").stdout)
        assert f"Migration #{rows['proposal']} rejected by alice." in out and "DDL" not in out

    def test_review_json(self, api, rows):
        api.reply = (200, {"id": rows["old"], "status": "APPLIED", "reviewed_by": "alice"})
        result = invoke("migrations", "approve", rows["old"], "-r", "alice", "-y", "--json")
        assert result.exit_code == 0, result.output
        assert json.loads(result.stdout) == {
            "id": rows["old"], "status": "APPLIED", "reviewed_by": "alice", "executed": False,
        }

    def test_resolve_does_not_claim_the_reviewer_was_recorded(self, rows):
        result = invoke("dlq", "resolve", rows["open"], "-r", "alice", "-y")
        assert f"DLQ entry #{rows['open']} marked resolved." in flat(result.stdout)
        assert "alice" not in result.output

    def test_resolve_json(self, api, rows):
        api.reply = (200, {"id": rows["open"], "status": "x", "reviewed_by": "alice", "executed": False})
        result = invoke("dlq", "resolve", rows["open"], "-r", "alice", "-y", "--json")
        assert json.loads(result.stdout) == {"id": rows["open"], "resolved": True}

    @ALL_COMMANDS
    def test_quiet(self, api, rows, command, key):
        result = invoke(*command, rows[key], "-r", "alice", "-y", "--quiet")
        assert (result.exit_code, result.output) == (0, "")
        assert len(api.requests) == 1


# ── Nothing to send ──────────────────────────────────────────────────────────


class TestNothingToSend:
    @pytest.mark.parametrize("command", [c for c, _ in COMMANDS], ids=["approve", "reject", "resolve"])
    def test_missing_id(self, api, command):
        message = error(invoke(*command, 999999999, "-r", "alice", "-y"))
        assert "not found" in message and "999999999" in message
        assert api.requests == []

    @pytest.mark.parametrize("action", ["approve", "reject"])
    @pytest.mark.parametrize("key, status", [("applied", "APPLIED"), ("rolled_back", "ROLLED_BACK")])
    def test_migration_not_pending(self, api, rows, tty, action, key, status):
        result = invoke("migrations", action, rows[key])   # no reviewer is asked for either
        message = error(result)
        assert f"not waiting for review (status {status})" in message and "Nothing was sent" in message
        assert result.stdout == "" and api.requests == []

    @pytest.mark.parametrize("flags", [("-y",), ()])
    def test_dlq_already_resolved(self, api, rows, flags):
        result = invoke("dlq", "resolve", rows["resolved"], *flags)
        assert result.exit_code == 0, result.output
        assert "already resolved. Nothing was sent." in flat(result.stdout)
        assert api.requests == []

    def test_dlq_already_resolved_json_and_quiet(self, api, rows):
        result = invoke("dlq", "resolve", rows["resolved"], "--json")
        assert json.loads(result.stdout) == {
            "id": rows["resolved"], "resolved": True, "already_resolved": True,
        }
        quiet = invoke("dlq", "resolve", rows["resolved"], "-q")
        assert (quiet.exit_code, quiet.output, api.requests) == (0, "", [])

    def test_database_down(self, api, monkeypatch):
        monkeypatch.setattr(settings, "replica_postgres_dsn", "postgresql://u:secretpw@localhost:1/db")
        message = error(invoke("migrations", "approve", 1, "-r", "alice", "-y"))
        assert "database unreachable" in message and "secretpw" not in message
        assert api.requests == []


# ── Confirmation ─────────────────────────────────────────────────────────────


class TestRefusedWithoutYes:
    @ALL_COMMANDS
    def test_stdin_not_a_terminal(self, api, rows, command, key):
        result = invoke(*command, rows[key], "-r", "alice", answers="y\n")
        assert "stdin is not a terminal" in error(result) and "--yes" in result.stderr
        assert api.requests == []

    @ALL_COMMANDS
    def test_json_even_on_a_terminal(self, api, rows, tty, command, key):
        result = invoke(*command, rows[key], "-r", "alice", "--json", answers="y\n")
        assert result.stdout == ""
        assert "--yes" in json.loads(error(result))["error"]
        assert api.requests == []


class TestPrompt:
    @ALL_COMMANDS
    @pytest.mark.parametrize("answer", ["y\n", "YES\n"])
    def test_yes(self, api, rows, tty, command, key, answer):
        result = invoke(*command, rows[key], "-r", "alice", answers=answer)
        assert result.exit_code == 0, result.output
        assert len(api.requests) == 1

    @ALL_COMMANDS
    @pytest.mark.parametrize("answer", ["n\n", "\n", "yep\n", ""], ids=["no", "enter", "other", "ctrl-d"])
    def test_declined(self, api, rows, tty, command, key, answer):
        result = invoke(*command, rows[key], "-r", "alice", answers=answer)
        assert result.exit_code == 1, result.output
        assert "Cancelled" in result.stdout and result.stderr == ""
        assert api.requests == []

    def test_quiet_still_shows_what_is_asked(self, rows, tty):
        out = invoke("migrations", "approve", rows["proposal"], "-r", "a", "-q", answers="y\n").stdout
        assert "END_OF_DDL" in out and "cannot be undone" in out and "[y/N]" in out
        assert "approved by" not in out

    @pytest.mark.parametrize("action, key, consequence", [
        ("approve", "proposal", "Approving runs this DDL and changes the column type. This cannot be undone."),
        ("approve", "old", "This DDL has already run. Approving only changes the log."),
        ("reject", "proposal", "Rejecting is permanent: no further proposal will be made for this column."),
        ("reject", "old", "This DDL has already run and is not undone. Rejecting only changes the log."),
    ])
    def test_consequence(self, rows, tty, action, key, consequence):
        out = flat(invoke("migrations", action, rows[key], "-r", "alice", answers="n\n").stdout)
        assert consequence in out
        assert rows["table"] in out and "PENDING_REVIEW" in out
        assert ("column amount" if key == "proposal" else "column —") in out

    @pytest.mark.parametrize("width", ["37", "60", "80", "200"])
    def test_every_character_of_a_long_ddl_is_shown(self, rows, tty, monkeypatch, width):
        monkeypatch.setenv("COLUMNS", width)
        out = invoke("migrations", "approve", rows["proposal"], "-r", "a", answers="n\n").stdout
        squeezed = "".join(out.split())
        assert "".join(rows["long_ddl"].split()) in squeezed

    def test_dlq_entry(self, rows, tty):
        out = invoke("dlq", "resolve", rows["open"], "-r", "alice", answers="n\n").stdout
        assert rows["table"] in out and "TYPE_CONFLICT" in out and "unresolved" in out
        assert "[/b]" in out and "second line" in out and "\x1b" not in out
        assert "payload is not sent again" in flat(out)


class TestReviewer:
    @ALL_COMMANDS
    def test_asked_on_a_terminal(self, api, rows, tty, command, key):
        result = invoke(*command, rows[key], answers="\n  \n bob \ny\n")   # blank: asked again
        assert result.exit_code == 0, result.output
        assert result.stdout.count("Reviewer name:") == 3
        assert api.requests[0][2]["reviewer_name"] == "bob"

    def test_yes_skips_the_confirmation_not_the_name(self, api, rows, tty):
        result = invoke("migrations", "reject", rows["proposal"], "-y", answers="bob\n")
        assert result.exit_code == 0, result.output
        assert "[y/N]" not in result.stdout
        assert api.requests[0][2]["reviewer_name"] == "bob"

    def test_ctrl_d_at_the_name(self, api, rows, tty):
        result = invoke("migrations", "approve", rows["proposal"], answers="")
        assert result.exit_code == 1 and "Cancelled" in result.stdout
        assert api.requests == []

    @ALL_COMMANDS
    def test_required_without_a_terminal(self, api, rows, command, key):
        assert "--reviewer" in error(invoke(*command, rows[key], "-y", answers="bob\n"))
        assert api.requests == []

    def test_not_asked_with_json(self, api, rows, tty):
        result = invoke("migrations", "approve", rows["proposal"], "-y", "--json", answers="bob\n")
        assert "--reviewer" in json.loads(error(result))["error"]
        assert result.stdout == "" and api.requests == []

    @pytest.mark.parametrize("name", ["", "   "])
    def test_blank_option(self, api, rows, name):
        assert "empty" in error(invoke("dlq", "resolve", rows["open"], "-r", name, "-y"))
        assert api.requests == []


# ── Errors from the API ──────────────────────────────────────────────────────


class TestApiErrors:
    @ALL_COMMANDS
    @pytest.mark.parametrize("status", [404, 409, 422, 503])
    def test_detail_is_printed_literally(self, api, rows, command, key, status):
        api.reply = (status, {"detail": "column [/b] 'x' holds 3 values that do not fit :x:"})
        result = invoke(*command, rows[key], "-r", "alice", "-y")
        message = error(result)
        assert f"HTTP {status}: column [/b] 'x' holds 3 values that do not fit :x:" in message
        assert "outcome" not in message and result.stdout == ""

    def test_json_error(self, api, rows):
        api.reply = (409, {"detail": "not waiting"})
        result = invoke("migrations", "approve", rows["proposal"], "-r", "a", "-y", "--json")
        assert json.loads(error(result)) == {"error": "HTTP 409: not waiting"}

    @ALL_COMMANDS
    @pytest.mark.parametrize("reply", [
        (500, {"detail": "Failed: connection lost"}), (502, b"Bad gateway"),
        (200, b"<html></html>"), (200, {}), DROP,
    ], ids=["500", "502", "not-json", "empty-object", "dropped"])
    def test_outcome_unknown(self, api, rows, command, key, reply):
        api.reply = reply
        message = error(invoke(*command, rows[key], "-r", "alice", "-y"))
        check = (f"driftengine dlq inspect {rows[key]}" if command[0] == "dlq"
                 else "driftengine migrations list --status ALL")
        assert "outcome is unknown" in message and check in message

    def test_review_answer_without_a_status(self, api, rows):
        api.reply = (200, {"id": rows["proposal"]})
        assert "outcome is unknown" in error(
            invoke("migrations", "approve", rows["proposal"], "-r", "a", "-y"))

    @ALL_COMMANDS
    def test_timeout(self, api, rows, monkeypatch, command, key):
        assert writes.REQUEST_TIMEOUT_S == 30.0
        monkeypatch.setattr(writes, "REQUEST_TIMEOUT_S", 0.2)
        api.reply = HOLD
        message = error(invoke(*command, rows[key], "-r", "alice", "-y"))
        assert "No answer from the API within 0.2s" in message
        assert "outcome is unknown" in message and "driftengine" in message
        assert len(api.requests) == 1   # not retried

    @ALL_COMMANDS
    def test_server_down(self, rows, monkeypatch, command, key):
        monkeypatch.setattr(system_cmd, "API_BASE_URL", CLOSED_PORT_URL)
        message = error(invoke(*command, rows[key], "-r", "alice", "-y"))
        assert "FastAPI server not reachable at localhost:1." in message
        assert "uvicorn app.main:app" in message and "Nothing was changed" in message
        assert "outcome" not in message


# ── Ctrl+C ───────────────────────────────────────────────────────────────────

_CLI = """
import signal, sys
signal.signal(signal.SIGINT, signal.default_int_handler)
from app.cli.commands import system
from app.cli.main import app
from app.config import settings
system.API_BASE_URL = sys.argv.pop(1)
settings.replica_postgres_dsn = sys.argv.pop(1)
app()
"""


def read_until(stream, marker: str) -> str:
    seen, deadline = b"", time.monotonic() + 30
    while marker.encode() not in seen:
        assert select.select([stream], [], [], max(0, deadline - time.monotonic()))[0], seen
        chunk = os.read(stream.fileno(), 4096)
        assert chunk, f"the CLI exited before {marker!r}: {seen!r}"
        seen += chunk
    return seen.decode()


def interrupt(url: str, *args, wait_for: str | threading.Event):
    """Run the CLI on a terminal, send SIGINT once it waits; (code, stderr)."""
    leader, follower = pty.openpty()
    process = subprocess.Popen(
        [sys.executable, "-c", _CLI, url, TEST_DSN, *map(str, args)], cwd=REPO_ROOT,
        stdin=follower, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
    )
    try:
        if isinstance(wait_for, str):
            read_until(process.stdout, wait_for)
        else:
            assert wait_for.wait(30), "the CLI sent no request"
        time.sleep(0.3)
        process.send_signal(signal.SIGINT)
        _, err = process.communicate(timeout=15)
        return process.returncode, err.decode()
    finally:
        process.kill()
        process.wait()
        os.close(leader)
        os.close(follower)


class TestCtrlC:
    @ALL_COMMANDS
    def test_at_the_confirmation(self, api, rows, command, key):
        code, err = interrupt(api.url, *command, rows[key], "-r", "alice", wait_for="[y/N]: ")
        assert code == 130, err
        assert "nothing was changed" in err and "Traceback" not in err
        assert api.requests == []

    def test_at_the_name(self, api, rows):
        code, err = interrupt(
            api.url, "migrations", "approve", rows["proposal"], wait_for="Reviewer name: ")
        assert code == 130, err
        assert "nothing was changed" in err and api.requests == []

    @ALL_COMMANDS
    def test_after_the_request_was_sent(self, api, rows, command, key):
        api.reply = HOLD
        code, err = interrupt(api.url, *command, rows[key], "-r", "alice", "-y", wait_for=api.asked)
        assert code == 130, err
        assert "outcome is unknown" in err and "driftengine" in err
        assert "nothing was changed" not in err and "Traceback" not in err


# ── Old ADD COLUMN proposals ─────────────────────────────────────────────────


@pytest.fixture
def add_column(rows):
    """A pending proposal that older versions made: ADD COLUMN, with column_name set."""
    with psycopg.connect(TEST_DSN, autocommit=True) as conn:
        row_id = conn.execute(
            "INSERT INTO schema_migration_log "
            "(table_name, column_name, ddl_statement, drift_type, status) "
            "VALUES (%s, 'amount_v2', %s, 'TYPE_CONFLICT', 'PENDING_REVIEW') RETURNING id",
            (rows["table"], f'ALTER TABLE "{rows["table"]}" ADD COLUMN amount_v2 TEXT'),
        ).fetchone()[0]
        yield row_id
        conn.execute("DELETE FROM schema_migration_log WHERE id = %s", (row_id,))


class TestOldAddColumnProposal:
    @pytest.mark.parametrize("extra", [(), ("-r", "a", "--yes"), ("--json", "-r", "a", "--yes")])
    def test_approve_is_refused_and_nothing_is_sent(self, api, add_column, extra):
        result = invoke("migrations", "approve", add_column, *extra)
        message = flat(error(result))
        assert "can only be rejected" in message and "Nothing was sent" in message
        assert f"driftengine migrations reject {add_column}" in message
        assert result.stdout == "" and api.requests == []

    def test_it_is_said_before_anything_is_asked(self, api, add_column, tty):
        result = invoke("migrations", "approve", add_column, answers="alice\ny\n")
        assert "can only be rejected" in error(result)
        assert "Approving runs this DDL" not in result.stdout and api.requests == []

    def test_reject_still_works(self, api, add_column):
        result = invoke("migrations", "reject", add_column, "-r", "a", "-y")
        assert result.exit_code == 0, result.output
        assert [body["action"] for _, _, body in api.requests] == ["reject"]

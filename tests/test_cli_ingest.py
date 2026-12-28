"""
tests/test_cli_ingest.py
────────────────────────
CLI Phase 3: `driftengine ingest send`.

The HTTP side is faked by a stub server on a free local port, so every assertion
about the request is about the bytes that really went over the wire.  No
database, Redis or running API is needed.
"""
import codecs
import json
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

import pytest
from typer.testing import CliRunner

from app.cli.commands import ingest as ingest_cmd
from app.cli.commands import system as system_cmd
from app.cli.main import app
from app.ingestion.adapters.flat_json_adapter import FlatJsonAdapter
from app.ingestion.errors import PayloadValidationError

runner = CliRunner()

FIXTURE = Path(__file__).resolve().parent / "fixtures" / "payload.json"
JOB_ID = "3f2b9c1e-8a47-4d52-9e10-5b6c7d8e9f01"

# Everything a parse-and-dump round trip would change: spacing, key order,
# duplicate keys, a number a float cannot hold, escapes and raw UTF-8.
AWKWARD = (
    '{  "zeta" : 1,\n\t"amount": 12345678901234567.89,"name":"Zoë \\u00e9",\n'
    ' "dup": 1, "dup": 2, "nested": {"b":1,"a":2}  }\n'
).encode()


# ── Stub API ─────────────────────────────────────────────────────────────────


class Stub:
    """What the fake API answers, and what it was sent."""

    def __init__(self) -> None:
        self.requests: list[tuple[str, str, dict, bytes]] = []
        self.delay = 0.0
        self.drop = False
        self.ok()

    def ok(self, terminal="SUCCESS", reason="Inserted row id=1", table="orders"):
        self.reply(200, {"status": "ok", "table": table, "terminal_status": terminal,
                         "terminal_reason": reason}, {"X-Job-ID": JOB_ID})

    def reply(self, status, body, headers=None):
        self.status = status
        self.body = body if isinstance(body, bytes) else json.dumps(body).encode()
        self.headers = headers or {}

    @property
    def sent(self) -> bytes:
        assert len(self.requests) == 1
        return self.requests[0][3]


@pytest.fixture
def api(monkeypatch):
    stub = Stub()

    class Handler(BaseHTTPRequestHandler):
        def do_POST(self):
            body = self.rfile.read(int(self.headers["Content-Length"]))
            headers = {k.lower(): v for k, v in self.headers.items()}
            stub.requests.append((self.command, self.path, headers, body))
            time.sleep(stub.delay)
            if stub.drop:
                self.close_connection = True
                return
            try:
                self.send_response(stub.status)
                for name, value in stub.headers.items():
                    self.send_header(name, value)
                self.send_header("Content-Length", str(len(stub.body)))
                self.end_headers()
                self.wfile.write(stub.body)
            except OSError:  # the client timed out and left
                pass

        def log_message(self, *args):
            pass

    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    thread = threading.Thread(target=server.serve_forever, args=(0.02,), daemon=True)
    thread.start()
    monkeypatch.setattr(system_cmd, "API_BASE_URL", f"http://127.0.0.1:{server.server_port}")
    yield stub
    server.shutdown()
    server.server_close()
    thread.join(timeout=5)


@pytest.fixture
def write(tmp_path):
    def _write(content: bytes, name: str = "payload.json") -> str:
        path = tmp_path / name
        path.write_bytes(content)
        return str(path)

    return _write


def send(*args: str, **kwargs):
    return runner.invoke(app, ["ingest", "send", *args], **kwargs)


def error_of(result) -> str:
    """The message of a failed command: exit 1, stderr only, no traceback."""
    assert result.exit_code == 1, result.output
    assert result.stdout == ""
    assert "Traceback" not in result.stderr
    assert "Error: " in result.stderr
    return result.stderr


# ── The request ──────────────────────────────────────────────────────────────


class TestRequest:
    def test_post_to_ingest_sync_as_json(self, api):
        assert send(str(FIXTURE)).exit_code == 0
        method, path, headers, body = api.requests[0]
        assert (method, path) == ("POST", "/ingest/sync")
        assert headers["content-type"] == "application/json"
        assert body == FIXTURE.read_bytes()

    @pytest.mark.parametrize("raw", [
        b'{"table":"orders","payload":{"a":1}}',
        b'{\n  "payload": ' + AWKWARD + b',  "table": "orders"\n}\r\n',
        b'{"table": "orders", "payload": {"a": 1}, "source_id": "crm"}',
        codecs.BOM_UTF8 + b'{"table": "orders", "payload": {"a": 1}}',
        # Not the CLI's to judge: the API refuses these itself.
        b'{"table": "orders", "payload": []}',
        b'{"table": 5, "payload": {"a": 1}}',
    ], ids=["compact", "awkward", "source_id", "bom", "bad_payload", "bad_table"])
    def test_envelope_is_sent_exactly_as_read(self, api, write, raw):
        assert send(write(raw)).exit_code == 0
        assert api.sent == raw

    def test_bare_object_is_wrapped_around_the_original_text(self, api, write):
        assert send(write(AWKWARD), "--table", "orders").exit_code == 0
        assert api.sent == b'{"table": "orders", "payload": ' + AWKWARD + b"}"

    def test_bom_is_left_out_of_a_wrapped_body(self, api, write):
        assert send(write(codecs.BOM_UTF8 + b'{"a": 1}'), "-t", "orders").exit_code == 0
        assert api.sent == b'{"table": "orders", "payload": {"a": 1}}'

    def test_bare_object_with_a_payload_key_is_still_bare(self, api, write):
        raw = b'{"event": "x", "payload": {"a": 1}}'
        assert send(write(raw), "-t", "orders").exit_code == 0
        assert api.sent == b'{"table": "orders", "payload": ' + raw + b"}"

    @pytest.mark.parametrize("args", [["-"], []], ids=["dash", "no_argument"])
    def test_stdin(self, api, args):
        assert send(*args, "-t", "orders", input=AWKWARD).exit_code == 0
        assert api.sent == b'{"table": "orders", "payload": ' + AWKWARD + b"}"

    @pytest.mark.parametrize("flag", ["orders", "Orders"])
    def test_matching_table_flag_leaves_the_file_alone(self, api, write, flag):
        raw = b'{"table":"ORDERS","payload":{"a":1}}'
        assert send(write(raw), "--table", flag).exit_code == 0
        assert api.sent == raw

    def test_duplicate_keys_still_reach_the_api_and_are_refused_there(self, write):
        """The point of not re-serialising: the real adapter sees both values."""
        body = ingest_cmd.build_body(b'{"a": 1, "a": 2}', "orders")
        with pytest.raises(PayloadValidationError, match="Duplicate key 'a'"):
            FlatJsonAdapter().normalize(body)
        normalized = FlatJsonAdapter().normalize(ingest_cmd.build_body(b'{"a": 1}', "orders"))
        assert (normalized.target_table, normalized.payload) == ("orders", {"a": 1})


# ── Refused before any request ───────────────────────────────────────────────


class TestLocalErrors:
    @pytest.mark.parametrize("raw, args, needle", [
        (b'{"table": "a", "payload": {"x": 1}}', ["-t", "b"], "--table is 'b' but"),
        (b'{"table": 5, "payload": {"x": 1}}', ["-t", "b"], "--table is 'b' but"),
        (b'{"table": "a", "x": 1}', ["-t", "b"], "--table is 'b' but"),
        (b'{"table": "a", "x": 1}', [], 'no "payload"'),
        (b'{"table": "a", "payload": {"x": 1}, "extra": 2}', [], "ignore these keys"),
        (b'{"x": 1}', [], "Provide --table"),
        (b'{"payload": {"a": 1}}', ["-t", "a"], 'create a column called "payload"'),
        (b'{"payload": 5}', ["-t", "a"], 'create a column called "payload"'),
        (b'{"x": 1}', ["-t", "bad-name"], "Invalid table name"),
        (b'{"x": 1}', ["-t", ""], "Invalid table name"),
        (b"{not json", ["-t", "a"], "Invalid JSON"),
        (b"", ["-t", "a"], "Invalid JSON"),
        (b'{"x": 1} {"y": 2}', ["-t", "a"], "Invalid JSON"),
        (b"[1, 2]", ["-t", "a"], "object at the top level"),
        ('{"x": "é"}'.encode("latin-1"), ["-t", "a"], "not UTF-8"),
        ('{"x": 1}'.encode("utf-16"), ["-t", "a"], "not UTF-8"),
        (b"[" * 100_000, ["-t", "a"], "Invalid JSON"),
    ])
    def test_refused(self, api, write, raw, args, needle):
        assert needle in error_of(send(write(raw), *args))
        assert api.requests == []

    def test_missing_file(self, api):
        assert "File not found: no/such.json" in error_of(send("no/such.json"))

    def test_directory(self, api, tmp_path):
        assert "Cannot read" in error_of(send(str(tmp_path)))

    def test_no_file_on_a_terminal(self, api, monkeypatch):
        monkeypatch.setattr(ingest_cmd, "is_tty", lambda: True)
        assert "Provide a JSON file path" in error_of(send())
        assert api.requests == []

    def test_json_mode_error_is_one_object_on_stderr(self, api):
        result = send("no/such.json", "--json")
        assert result.exit_code == 1 and result.stdout == ""
        assert json.loads(result.stderr) == {"error": "File not found: no/such.json"}


# ── Results ──────────────────────────────────────────────────────────────────


class TestResult:
    def test_success_line(self, api):
        result = send(str(FIXTURE))
        assert result.exit_code == 0, result.output
        line = result.stdout.strip()
        assert "\n" not in line
        for part in ("✓", "SUCCESS", "orders", f"(job: {JOB_ID})", "Inserted row id=1"):
            assert part in line

    @pytest.mark.parametrize("terminal, reason, icon", [
        ("DLQ", "TYPE_CONFLICT: column amount is numeric", "✗"),
        ("PENDING_REVIEW", "LLM_GENERATED [amount] requires sign-off", "⚠"),
        ("DB_UNAVAILABLE", "database unreachable", "✗"),
    ])
    def test_anything_but_success_exits_1(self, api, terminal, reason, icon):
        api.ok(terminal, reason)
        result = send(str(FIXTURE))
        assert result.exit_code == 1
        assert result.stderr == ""
        for part in (icon, terminal, reason, JOB_ID):
            assert part in result.stdout

    def test_no_terminal_status(self, api):
        api.ok(None, None)
        result = send(str(FIXTURE))
        assert result.exit_code == 1 and "UNKNOWN" in result.stdout

    def test_json(self, api):
        result = send(str(FIXTURE), "--json")
        assert result.exit_code == 0 and result.stderr == ""
        data = json.loads(result.stdout)
        assert data.pop("duration_s") >= 0
        assert data == {"job_id": JOB_ID, "table": "orders", "terminal_status": "SUCCESS",
                        "terminal_reason": "Inserted row id=1"}

    def test_json_dlq_exits_1_with_the_result_on_stdout(self, api):
        api.ok("DLQ", "TYPE_CONFLICT")
        result = send(str(FIXTURE), "--json")
        assert result.exit_code == 1
        assert json.loads(result.stdout)["terminal_status"] == "DLQ"

    def test_an_api_without_the_header_still_works(self, api):
        api.headers = {}
        assert "(job: —)" in send(str(FIXTURE)).stdout
        assert json.loads(send(str(FIXTURE), "--json").stdout)["job_id"] is None

    @pytest.mark.parametrize("terminal, code", [("SUCCESS", 0), ("DLQ", 1)])
    def test_quiet(self, api, terminal, code):
        api.ok(terminal)
        result = send(str(FIXTURE), "--quiet")
        assert (result.exit_code, result.output) == (code, "")

    def test_watch_is_accepted_and_still_sends(self, api):
        result = send(str(FIXTURE), "--watch")
        assert result.exit_code == 0
        assert "--watch is not available yet" in result.stderr
        assert "SUCCESS" in result.stdout and len(api.requests) == 1

    def test_watch_keeps_json_stdout_clean(self, api):
        result = send(str(FIXTURE), "-w", "--json")
        assert json.loads(result.stdout)["terminal_status"] == "SUCCESS"

    def test_yes_and_the_alias(self, api):
        assert send(str(FIXTURE), "--yes").exit_code == 0
        assert runner.invoke(app, ["i", "send", str(FIXTURE)]).exit_code == 0

    def test_help(self):
        result = send("--help")
        assert result.exit_code == 0
        for option in ("--table", "--watch", "--json", "--quiet", "--yes"):
            assert option in result.stdout


# ── API errors ───────────────────────────────────────────────────────────────


class TestApiErrors:
    @pytest.mark.parametrize("status, detail", [
        (422, "Payload key 'a[/b]' is not safe: it must match [A-Za-z_][A-Za-z0-9_]{0,62}."),
        (415, "Content-Type must be application/json."),
        (400, "source_id must be 1-64 characters from [A-Za-z0-9_.-]."),
        (501, "The adapter is not implemented."),
    ])
    def test_the_apis_detail_is_shown(self, api, status, detail):
        api.reply(status, {"detail": detail})
        message = error_of(send(str(FIXTURE)))
        assert f"HTTP {status}: {detail}" in message
        assert "Retry-After" not in message and "Job id" not in message

    @pytest.mark.parametrize("status, seconds", [(429, "7"), (503, "30")])
    def test_retry_after(self, api, status, seconds):
        api.reply(status, {"detail": "Slow down."}, {"Retry-After": seconds})
        message = error_of(send(str(FIXTURE)))
        assert f"HTTP {status}: Slow down." in message
        assert f"Retry-After: {seconds} seconds" in message

    def test_503_enqueue_failure_names_the_job(self, api):
        api.reply(503, {"detail": "The job queue is unavailable.", "job_id": JOB_ID},
                  {"Retry-After": "5"})
        message = error_of(send(str(FIXTURE)))
        assert "Retry-After: 5 seconds" in message
        assert f"driftengine jobs inspect {JOB_ID}" in message

    def test_crashed_job(self, api):
        api.reply(500, {"detail": "RuntimeError: graph blew up", "job_id": JOB_ID},
                  {"X-Job-ID": JOB_ID})
        message = error_of(send(str(FIXTURE)))
        assert "HTTP 500: RuntimeError: graph blew up" in message
        assert f"driftengine jobs inspect {JOB_ID}" in message

    def test_timeout_of_the_job(self, api):
        detail = f"Job {JOB_ID} did not finish within 110s."
        api.reply(504, {"detail": detail, "job_id": JOB_ID}, {"X-Job-ID": JOB_ID})
        message = error_of(send(str(FIXTURE)))
        assert f"HTTP 504: {detail}" in message
        assert f"Job id: {JOB_ID}" in message
        assert f"Check it with: driftengine jobs inspect {JOB_ID}" in message

    def test_json_mode(self, api):
        api.reply(504, {"detail": "Too slow.", "job_id": JOB_ID})
        result = send(str(FIXTURE), "--json")
        assert result.exit_code == 1 and result.stdout == ""
        message = json.loads(result.stderr)["error"]
        assert message.startswith("HTTP 504: Too slow.") and JOB_ID in message

    def test_quiet_still_reports_errors(self, api):
        api.reply(422, {"detail": "No."})
        assert "HTTP 422: No." in error_of(send(str(FIXTURE), "-q"))

    @pytest.mark.parametrize("body, shown", [
        (b"Internal Server Error", "HTTP 500: Internal Server Error"),
        (b"", "HTTP 500: Internal Server Error"),
        (b'["odd"]', 'HTTP 500: ["odd"]'),
        (b'{"detail": [{"msg": "bad"}]}', 'HTTP 500: [{"msg": "bad"}]'),
    ])
    def test_bodies_without_a_detail_string(self, api, body, shown):
        api.reply(500, body)
        assert shown in error_of(send(str(FIXTURE)))

    @pytest.mark.parametrize("body", [b"<html>", b"[]", b'{"status": "ok"}'])
    def test_a_200_that_is_not_an_ingest_result(self, api, body):
        api.reply(200, body)
        assert "Unexpected response" in error_of(send(str(FIXTURE)))


# ── No answer ────────────────────────────────────────────────────────────────


class TestNoAnswer:
    def test_server_not_running(self, monkeypatch):
        monkeypatch.setattr(system_cmd, "API_BASE_URL", "http://localhost:1")
        message = error_of(send(str(FIXTURE)))
        assert "FastAPI server not reachable at localhost:1." in message
        assert "uvicorn app.main:app" in message and "worker_manager" in message

    def test_no_response_in_time(self, api, monkeypatch):
        monkeypatch.setattr(ingest_cmd, "RESPONSE_TIMEOUT_S", 0.2)
        api.delay = 0.6
        message = error_of(send(str(FIXTURE)))
        assert "No answer from the API within 0.2s" in message
        assert "driftengine jobs list" in message

    def test_connection_dropped(self, api):
        api.drop = True
        message = error_of(send(str(FIXTURE)))
        assert "The request to the API failed" in message
        assert "driftengine jobs list" in message

    def test_waits_longer_than_the_api_does(self):
        from app.config import Settings

        assert ingest_cmd.RESPONSE_TIMEOUT_S > Settings.model_fields["ingest_sync_timeout_s"].default

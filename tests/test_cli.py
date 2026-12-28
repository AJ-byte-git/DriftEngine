"""
tests/test_cli.py
─────────────────
CLI Phase 1: command tree, hidden aliases and `system health`.

The health tests run against the live `driftengine` compose stack (Postgres
5433, Redis 6380, API 8000). The one that needs the API is skipped when nothing
listens on 8000. They are read-only: Postgres gets `SELECT 1`, Redis
gets a PING (only ever against DB 15 — never DB 0, nothing is written), and the
API gets `GET /health`.
"""
import json
import os
import socket
import subprocess
import sys
import threading
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path

import pytest
import typer
from typer.testing import CliRunner

from app.cli.commands import system as system_cmd
from app.cli.main import app
from app.cli.util import command_errors
from app.config import settings

runner = CliRunner(mix_stderr=False)

REPO_ROOT = Path(__file__).resolve().parent.parent
LIVE_REDIS_URL = "redis://localhost:6380/15"  # never DB 0
CLOSED_PORT_URL = "localhost:1"  # nothing listens here


def _health_json(*extra: str):
    result = runner.invoke(app, ["system", "health", "--json", *extra])
    return result, json.loads(result.stdout)


@pytest.fixture
def live_redis(monkeypatch):
    monkeypatch.setattr(settings, "redis_url", LIVE_REDIS_URL)


@pytest.fixture
def live_api():
    """Skip when nothing listens on 8000. Whatever does listen is tested."""
    try:
        socket.create_connection(("localhost", 8000), timeout=1.0).close()
    except OSError:
        pytest.skip("no API listening on localhost:8000")


# ── command tree ─────────────────────────────────────────────────────────────


class TestHelp:
    def test_root_help(self):
        result = runner.invoke(app, ["--help"])
        assert result.exit_code == 0
        for group in ("ingest", "jobs", "schema", "migrations", "dlq", "system"):
            assert group in result.stdout

    def test_root_help_hides_aliases(self):
        result = runner.invoke(app, ["--help"])
        names = {
            line.strip("│ ").split()[0]
            for line in result.stdout.splitlines()
            if line.startswith("│")
        }
        assert {"i", "j", "s", "sys"}.isdisjoint(names)

    def test_system_help(self):
        result = runner.invoke(app, ["system", "--help"])
        assert result.exit_code == 0
        assert "health" in result.stdout

    def test_system_health_help(self):
        result = runner.invoke(app, ["system", "health", "--help"])
        assert result.exit_code == 0
        assert "--json" in result.stdout and "--quiet" in result.stdout

    @pytest.mark.parametrize("group", ["ingest", "jobs", "schema", "migrations", "dlq"])
    def test_stub_group_help(self, group):
        result = runner.invoke(app, [group, "--help"])
        assert result.exit_code == 0
        assert "Usage" in result.stdout

    @pytest.mark.parametrize("alias", ["i", "j", "s", "sys"])
    def test_hidden_alias_help(self, alias):
        result = runner.invoke(app, [alias, "--help"])
        assert result.exit_code == 0
        assert "Usage" in result.stdout

    def test_sys_alias_runs_health(self, live_redis):
        result = runner.invoke(app, ["sys", "health", "--json"])
        assert json.loads(result.stdout)["database"] == "ok"


# ── system health: live stack ────────────────────────────────────────────────


class TestHealthLive:
    def test_json_all_ok(self, live_api, live_redis):
        result, data = _health_json()
        assert result.exit_code == 0
        assert data == {"api": "ok", "database": "ok", "redis": "ok"}

    def test_table_output(self, live_redis):
        result = runner.invoke(app, ["system", "health"])
        assert result.exit_code == 0
        assert "System Health" in result.stdout
        for row in ("API", "Database", "Redis"):
            assert row in result.stdout
        assert "● ok" in result.stdout
        assert "Queue depth" not in result.stdout  # B3/B4 — not in Phase 1

    def test_quiet_prints_nothing_on_success(self, live_redis):
        result = runner.invoke(app, ["system", "health", "--quiet"])
        assert result.exit_code == 0
        assert result.output.strip() == ""


# ── API row ──────────────────────────────────────────────────────────────────


class _Handler(BaseHTTPRequestHandler):
    status = 200
    body = b'{"status":"ok"}'

    def do_GET(self):
        self.send_response(self.status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(self.body)))
        self.end_headers()
        self.wfile.write(self.body)

    def log_message(self, *args):  # keep test output quiet
        pass


@pytest.fixture
def fake_api(monkeypatch):
    """Local HTTP server on an ephemeral port standing in for the API."""
    servers = []

    def _start(status: int, body: bytes) -> None:
        handler = type("H", (_Handler,), {"status": status, "body": body})
        server = HTTPServer(("127.0.0.1", 0), handler)
        threading.Thread(target=server.serve_forever, daemon=True).start()
        servers.append(server)
        monkeypatch.setattr(
            system_cmd, "API_BASE_URL", f"http://127.0.0.1:{server.server_port}"
        )

    yield _start
    for server in servers:
        server.shutdown()
        server.server_close()


class TestApiRow:
    def test_not_running_on_closed_port(self, monkeypatch, live_redis):
        monkeypatch.setattr(system_cmd, "API_BASE_URL", f"http://{CLOSED_PORT_URL}")
        result, data = _health_json()
        assert data["api"] == "not running"
        assert data["database"] == "ok"
        # API / Redis are informational: a healthy DB still exits 0.
        assert result.exit_code == 0

    def test_not_running_in_table(self, monkeypatch, live_redis):
        monkeypatch.setattr(system_cmd, "API_BASE_URL", f"http://{CLOSED_PORT_URL}")
        result = runner.invoke(app, ["system", "health"])
        assert "– not running" in result.stdout

    def test_http_error_status(self, fake_api, live_redis):
        fake_api(503, b"{}")
        _, data = _health_json()
        assert data["api"] == "error: HTTP 503"

    def test_unexpected_body(self, fake_api, live_redis):
        fake_api(200, b'{"status":"degraded"}')
        _, data = _health_json()
        assert data["api"] == "error: unexpected response"

    def test_non_json_body(self, fake_api, live_redis):
        fake_api(200, b"<html>nope</html>")
        _, data = _health_json()
        assert data["api"] == "error: unexpected response"


# ── Redis row ────────────────────────────────────────────────────────────────


class TestRedisRow:
    def test_unreachable_on_closed_port(self, monkeypatch):
        monkeypatch.setattr(settings, "redis_url", f"redis://{CLOSED_PORT_URL}/15")
        result, data = _health_json()
        assert data["redis"] == "unreachable"
        assert result.exit_code == 0

    def test_unreachable_in_table(self, monkeypatch):
        monkeypatch.setattr(settings, "redis_url", f"redis://{CLOSED_PORT_URL}/15")
        result = runner.invoke(app, ["system", "health"])
        assert "– unreachable" in result.stdout

    def test_not_configured_when_url_unset(self, monkeypatch):
        monkeypatch.setattr(settings, "redis_url", "")
        result, data = _health_json()
        assert data["redis"] == "not configured"
        assert result.exit_code == 0


# ── Database errors ──────────────────────────────────────────────────────────


class TestDatabaseError:
    @pytest.fixture(autouse=True)
    def bad_dsn(self, monkeypatch, live_redis):
        monkeypatch.setattr(
            settings,
            "postgres_dsn",
            f"postgresql+psycopg://nobody:nopass@{CLOSED_PORT_URL}/nodb",
        )

    def test_table_exit_1_no_traceback(self):
        result = runner.invoke(app, ["system", "health"])
        assert result.exit_code == 1
        assert "● error:" in result.stdout
        assert "Traceback" not in result.output
        assert "nopass" not in result.output  # DSN password never echoed

    def test_json_exit_1(self):
        result, data = _health_json()
        assert result.exit_code == 1
        assert data["database"].startswith("error:")
        assert data["redis"] == "ok"  # the other rows are still reported

    def test_quiet_exit_1_prints_error_only(self):
        result = runner.invoke(app, ["system", "health", "--quiet"])
        assert result.exit_code == 1
        assert "Error: database:" in result.stderr
        assert "System Health" not in result.output
        assert "Traceback" not in result.output


class TestMissingConfig:
    def test_missing_postgres_dsn_message(self, tmp_path):
        """No .env in cwd and no POSTGRES_DSN in env → the cli-spec §7 message."""
        env = {
            k: v
            for k, v in os.environ.items()
            if k.upper() not in {"POSTGRES_DSN", "GROQ_API_KEY", "GEMINI_API_KEY"}
        }
        proc = subprocess.run(
            [sys.executable, "-m", "app.cli", "system", "health"],
            cwd=tmp_path,
            env={**env, "PYTHONPATH": str(REPO_ROOT)},
            capture_output=True,
            text=True,
            timeout=60,
        )
        assert proc.returncode == 1
        assert "Error: POSTGRES_DSN not set." in proc.stderr
        assert (
            "Run from the project root where .env lives, "
            "or set POSTGRES_DSN in your shell." in proc.stderr
        )
        assert "Traceback" not in proc.stderr


# ── Audits over every command ────────────────────────────────────────────────


def _commands():
    """((group, name), click command) for every command."""
    root = typer.main.get_command(app)
    for group in ("ingest", "jobs", "schema", "migrations", "dlq", "system"):
        for name, command in root.commands[group].commands.items():
            yield (group, name), command


COMMANDS = dict(_commands())
EVERY = pytest.mark.parametrize("path", list(COMMANDS), ids=" ".join)

# A valid command line for each, to reach the database or the API.
ARGS = {
    ("ingest", "send"): ["tests/fixtures/payload.json", "-t", "orders"],
    ("jobs", "list"): [], ("jobs", "inspect"): ["abcd1234"], ("jobs", "track"): ["abcd1234"],
    ("schema", "show"): ["orders"], ("schema", "history"): ["orders"], ("schema", "stale"): [],
    ("migrations", "list"): [], ("migrations", "approve"): ["1", "-r", "a", "-y"],
    ("migrations", "reject"): ["1", "-r", "a", "-y"],
    ("dlq", "list"): [], ("dlq", "inspect"): ["1"], ("dlq", "resolve"): ["1", "-r", "a", "-y"],
    ("system", "health"): [], ("system", "stats"): [], ("system", "circuit-breakers"): [],
}


class TestAudit:
    def test_every_command_is_listed(self):
        assert set(COMMANDS) == set(ARGS)

    @EVERY
    def test_help_texts(self, path):
        command = COMMANDS[path]
        doc = " ".join((command.help or "").split())
        assert doc.endswith("."), path
        assert ". " not in doc, f"more than one sentence: {doc}"
        assert [p.name for p in command.params if not p.help] == []
        result = runner.invoke(app, [*path, "--help"])
        assert result.exit_code == 0, result.output
        shown = " ".join(result.stdout.replace("│", "").split())
        assert "default: None" not in shown
        for param in command.params:                  # and the help is really printed
            assert param.help.split()[0] in shown, param.name

    @pytest.mark.parametrize(
        "path", [p for p, c in COMMANDS.items() if any(x.required for x in c.params)], ids=" ".join
    )
    def test_a_missing_argument_is_a_usage_error(self, path):
        result = runner.invoke(app, list(path))
        assert result.exit_code == 2, result.output
        assert "Missing argument" in result.stderr
        assert result.stdout == ""

    @EVERY
    @pytest.mark.parametrize("flags", [("--json",), ("--quiet",), ()], ids=["json", "quiet", "plain"])
    def test_with_nothing_to_talk_to(self, path, flags, tmp_path):
        """Database, Redis and API all closed: an error, never a traceback."""
        proc = _isolated([*path, *ARGS[path], *flags], tmp_path)
        assert "Traceback" not in proc.stdout + proc.stderr, proc.stderr
        ok = path == ("system", "circuit-breakers")     # Redis is optional
        assert proc.returncode == (0 if ok else 1), proc.stdout + proc.stderr
        if "--json" in flags:
            if proc.stdout:
                json.loads(proc.stdout)
        elif "--quiet" in flags:
            assert proc.stdout == ""
            assert ok or "Error" in proc.stderr

    @EVERY
    def test_with_no_configuration(self, path, tmp_path):
        proc = _isolated([*path, *ARGS[path]], tmp_path, configured=False)
        assert "Traceback" not in proc.stdout + proc.stderr, proc.stderr
        assert proc.returncode in (0, 1)

    @pytest.mark.parametrize("args", [[], ["ingest"], ["j"], ["system"]], ids=str)
    def test_no_command_shows_help_and_no_empty_error(self, args):
        result = runner.invoke(app, args)
        assert result.exit_code in (0, 2)
        assert "Commands" in result.stdout + result.stderr
        assert "Error" not in result.stdout + result.stderr

    @pytest.mark.parametrize("command", [
        ["jobs", "list", "--json"], ["system", "stats", "--json"], ["system", "stats"],
        ["system", "health", "--json"],
    ], ids=" ".join)
    def test_a_closed_pipe(self, command):
        """`driftengine ... | head`: the reader goes away before the output is written."""
        read, write = os.pipe()
        os.close(read)
        try:
            proc = subprocess.run(
                [sys.executable, "-m", "app.cli", *command], cwd=REPO_ROOT, stdout=write,
                stderr=subprocess.PIPE, text=True, timeout=60,
                env={**os.environ, "REDIS_URL": LIVE_REDIS_URL},
            )
        finally:
            os.close(write)
        assert "Traceback" not in proc.stderr and "Exception ignored" not in proc.stderr, proc.stderr

    @pytest.mark.parametrize("json_out, printed", [(True, ""), (False, "Interrupted.")])
    def test_ctrl_c_in_a_read_command(self, capsys, json_out, printed):
        with pytest.raises(typer.Exit) as exit_:
            with command_errors(json_out=json_out):
                raise KeyboardInterrupt
        assert exit_.value.exit_code == 0
        assert capsys.readouterr().out.strip() == printed


def _isolated(args, tmp_path, *, configured: bool = True):
    """Run the CLI in a subprocess that can reach nothing."""
    env = {
        k: v for k, v in os.environ.items()
        if k.upper() not in {"POSTGRES_DSN", "REPLICA_POSTGRES_DSN", "REDIS_URL"}
    }
    env["PYTHONPATH"] = str(REPO_ROOT)
    if configured:
        env["POSTGRES_DSN"] = f"postgresql://u:p@{CLOSED_PORT_URL}/nodb"
        env["REDIS_URL"] = f"redis://{CLOSED_PORT_URL}/15"
    args = [str(REPO_ROOT / a) if a.startswith("tests/") else a for a in args]
    # cwd has no .env; the API address is a constant, so it is redirected in-process.
    code = (
        "from app.cli.commands import system; "
        f"system.API_BASE_URL = 'http://{CLOSED_PORT_URL}'; "
        + ("from app.cli import db; db._ACQUIRE_TIMEOUT_S = 1.0; " if configured else "")
        + "from app.cli.main import app; app(prog_name='driftengine')"
    )
    return subprocess.run(
        [sys.executable, "-c", code, *args], cwd=tmp_path, env=env,
        capture_output=True, text=True, timeout=60, stdin=subprocess.DEVNULL,
    )


# ── Short aliases ────────────────────────────────────────────────────────────


class TestAliases:
    @pytest.mark.parametrize("alias, group", [
        ("i", "ingest"), ("j", "jobs"), ("s", "schema"), ("sys", "system"),
    ])
    def test_has_the_same_commands_and_is_hidden(self, alias, group):
        commands = typer.main.get_command(app).commands
        assert commands[alias].hidden and not commands[group].hidden
        assert set(commands[alias].commands) == set(commands[group].commands)

    @pytest.mark.parametrize("args", [
        ["i", "send"], ["j", "list"], ["s", "show", "orders"], ["sys", "health"],
    ], ids=" ".join)
    def test_runs(self, args, tmp_path):
        args = args + ARGS[("ingest", "send")] if args == ["i", "send"] else args
        proc = _isolated(args, tmp_path)
        assert proc.returncode == 1, proc.stdout + proc.stderr     # reached the closed port
        assert "Traceback" not in proc.stderr
        assert "No such command" not in proc.stderr and "Usage:" not in proc.stderr

    @pytest.mark.parametrize("args", [["s", "show"], ["j", "inspect"]], ids=" ".join)
    def test_requires_arguments_too(self, args):
        assert runner.invoke(app, args).exit_code == 2

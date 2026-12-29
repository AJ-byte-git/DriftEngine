"""
tests/test_cli_read.py
──────────────────────
CLI Phase 2: the read-only commands (schema, jobs, migrations, dlq, system
stats / circuit-breakers).

Isolation:
  - The CLI pool is pointed at TEST_POSTGRES_DSN (etl_test) by the `cli_db`
    fixture (settings.replica_postgres_dsn), never at the live etl_db.
  - Seed rows go into etl_test system tables plus one scratch user table, all
    tagged with a unique per-run name and deleted on teardown.
  - Circuit-breaker keys are seeded in Redis DB 15 (conftest's autouse fixture
    pins settings.redis_url there and flushes it around every test).
"""
import json
import uuid

import psycopg
import pytest
import redis as redis_sync
from typer.testing import CliRunner

from app.cli import db as cli_db_module
from app.cli.main import app
from app.cli.output import print_error, set_json_errors
from app.cli.util import fmt_age, fmt_duration, truncate_lines, validate_table_name, CliError
from app.config import settings
from tests.conftest import TEST_DSN, TEST_REDIS_URL

runner = CliRunner(mix_stderr=False)

CLOSED_PORT_DSN = "postgresql://nobody:nopass@localhost:1/nodb"
CLOSED_REDIS_URL = "redis://localhost:1/0"


# ── Fixtures ─────────────────────────────────────────────────────────────────


@pytest.fixture(autouse=True)
def cli_db(monkeypatch):
    """Point the CLI's read-only pool at the test database; fresh pool per test."""
    monkeypatch.setattr(settings, "replica_postgres_dsn", TEST_DSN)
    monkeypatch.setenv("COLUMNS", "200")
    cli_db_module._cli_pool = None
    yield
    cli_db_module._cli_pool = None


@pytest.fixture(scope="module")
def seed():
    """Scratch table + system-table rows in etl_test, removed on teardown."""
    tag = uuid.uuid4().hex[:8]
    table = f"cli_t_{tag}"
    other = f"cli_o_{tag}"
    traceback_text = "\n".join(f"  File \"x.py\", line {i}, in f{i}" for i in range(1, 8))

    conn = psycopg.connect(TEST_DSN, autocommit=True)
    try:
        conn.execute(
            f"""CREATE TABLE "{table}" (
                id BIGSERIAL PRIMARY KEY,
                name VARCHAR(20) NOT NULL,
                amount NUMERIC(18,4),
                shipped_at TIMESTAMPTZ DEFAULT now()
            )"""
        )
        conn.execute(f'INSERT INTO "{table}" (name) VALUES (\'a\'), (\'b\'), (\'c\')')

        for status, drift, ddl, age in (
            ("APPLIED", "ADDITIVE_SCALAR", f'ALTER TABLE "{table}" ADD COLUMN x TEXT', "3 hours"),
            ("PENDING_REVIEW", "LLM_GENERATED",
             f'ALTER TABLE "{table}"\n    ADD COLUMN metadata JSONB', "2 hours"),
            ("ROLLED_BACK", "TYPE_CONFLICT", f'ALTER TABLE "{table}" ALTER COLUMN y TYPE INT', "1 hour"),
        ):
            conn.execute(
                "INSERT INTO schema_migration_log "
                "(applied_at, table_name, ddl_statement, drift_type, status, llm_generated) "
                f"VALUES (now() - interval '{age}', %s, %s, %s, %s, %s)",
                (table, ddl, drift, status, drift == "LLM_GENERATED"),
            )

        conn.execute(
            "INSERT INTO column_presence_log (table_name, column_name, absent_runs, status) "
            "VALUES (%s, 'old_col', 120, 'STALE_COLUMN_CANDIDATE'), (%s, 'live_col', 0, 'ACTIVE'), "
            "(%s, 'other_old', 130, 'STALE_COLUMN_CANDIDATE')",
            (table, table, other),
        )

        dlq = {}
        for key, reason, resolved in (
            ("open", "TYPE_CONFLICT", False),
            ("done", "MAX_RETRIES_EXCEEDED", True),
            ("other", "SHADOW_COLUMN_EXISTS", False),
        ):
            row = conn.execute(
                """INSERT INTO dlq_ingestion_failures
                   (target_table, raw_payload, failure_reason, pg_error_message,
                    pg_traceback, retry_count, last_attempted_sql, resolved)
                   VALUES (%s, %s::jsonb, %s, 'boom', %s, 3, %s, %s) RETURNING id""",
                (
                    other if key == "other" else table,
                    json.dumps({"k": "v"}),
                    reason,
                    traceback_text,
                    f'INSERT INTO "{table}" (name) VALUES (\'x\')',
                    resolved,
                ),
            ).fetchone()
            dlq[key] = row[0]

        yield {"table": table, "other": other, "dlq": dlq}
    finally:
        conn.execute(f'DROP TABLE IF EXISTS "{table}"')
        conn.execute("DELETE FROM schema_migration_log WHERE table_name = %s", (table,))
        conn.execute("DELETE FROM column_presence_log WHERE table_name IN (%s, %s)", (table, other))
        conn.execute("DELETE FROM dlq_ingestion_failures WHERE target_table IN (%s, %s)", (table, other))
        conn.close()


@pytest.fixture
def jobs():
    """Four ingestion_jobs rows (function-scoped so the empty-table test sees none)."""
    tag = uuid.uuid4().hex[:8]
    table = f"cli_j_{tag}"  # target_table label only; no such table exists
    ids = {k: f"clitest-{tag}-{k}" for k in ("succ", "run", "fail", "crash")}
    conn = psycopg.connect(TEST_DSN, autocommit=True)
    try:
        for key, status, terminal, reason, started, completed, enq in (
            ("succ", "SUCCESS", "SUCCESS", None, "10 seconds", "4.9 seconds", "2 minutes"),
            ("run", "RUNNING", None, None, "5 seconds", None, "5 seconds"),
            ("fail", "FAILED", "DLQ", "DLQ_WRITE_FAILED: boom", "1 hour", "59 minutes", "1 hour"),
            ("crash", "CRASHED", None, "LLM_CIRCUIT_OPEN", None, None, "30 seconds"),
        ):
            conn.execute(
                """INSERT INTO ingestion_jobs
                   (id, source_id, target_table, raw_payload, status, terminal_status,
                    terminal_reason, enqueued_at, started_at, completed_at, worker_id, result)
                   VALUES (%s, 'src_a', %s, '{"a": 1}'::jsonb, %s, %s, %s,
                           now() - %s::interval,
                           CASE WHEN %s::text IS NULL THEN NULL ELSE now() - %s::interval END,
                           CASE WHEN %s::text IS NULL THEN NULL ELSE now() - %s::interval END,
                           'worker-0', %s::jsonb)""",
                (
                    ids[key], table, status, terminal, reason, enq,
                    started, started, completed, completed,
                    json.dumps({"lines": list(range(30))}) if key == "succ" else None,
                ),
            )
        yield ids
    finally:
        conn.execute("DELETE FROM ingestion_jobs WHERE id LIKE %s", (f"clitest-{tag}-%",))
        conn.close()


def invoke(*args: str):
    return runner.invoke(app, list(args))


def jsn(*args: str):
    result = invoke(*args, "--json")
    assert result.exit_code == 0, result.output
    return json.loads(result.stdout)


def assert_clean_error(result, *, json_mode: bool = False) -> str:
    assert result.exit_code == 1
    assert "Traceback" not in result.output
    assert "Traceback" not in (result.stderr or "")
    if json_mode:
        return json.loads(result.stderr)["error"]
    return result.stderr


# ── Helpers (unit) ───────────────────────────────────────────────────────────


class TestHelpers:
    @pytest.mark.parametrize("name", ["orders", "_t1", "Tenants_2"])
    def test_valid_names(self, name):
        assert validate_table_name(name) == name

    @pytest.mark.parametrize(
        "name", ["orders\n", "orders ", "1orders", 'a"b', "a;drop", "a-b", "", "\norders", "tab\tle"]
    )
    def test_invalid_names(self, name):
        with pytest.raises(CliError):
            validate_table_name(name)

    def test_fmt_age(self):
        from datetime import datetime, timedelta, timezone

        now = datetime(2026, 1, 1, tzinfo=timezone.utc)
        assert fmt_age(now - timedelta(seconds=5), now=now) == "5s ago"
        assert fmt_age(now - timedelta(minutes=2), now=now) == "2m ago"
        assert fmt_age(now - timedelta(hours=1), now=now) == "1h ago"
        assert fmt_age(now - timedelta(days=3), now=now) == "3d ago"
        assert fmt_age(now - timedelta(minutes=5), now=now, suffix=False) == "5m"
        assert fmt_age(now + timedelta(seconds=9), now=now) == "0s ago"  # clock skew
        assert fmt_age(None) == "—"

    def test_fmt_duration(self):
        from datetime import datetime, timedelta, timezone

        t0 = datetime(2026, 1, 1, tzinfo=timezone.utc)
        assert fmt_duration(t0, t0 + timedelta(seconds=5.1)) == "5.1s"
        assert fmt_duration(t0, t0 + timedelta(seconds=125)) == "2m 05s"
        assert fmt_duration(t0, t0 + timedelta(seconds=3720)) == "1h 02m"
        assert fmt_duration(t0, None) == "—"
        assert fmt_duration(None, t0) == "—"

    def test_truncate_lines(self):
        assert truncate_lines("a\nb\nc\nd\ne", 3) == ("a\nb\nc", 2)
        assert truncate_lines("a\nb", 3) == ("a\nb", 0)
        assert truncate_lines(None, 3) == ("", 0)


class TestPrintError:
    @pytest.mark.parametrize("message", [
        "Payload key 'a[b]' is not safe",
        "Payload key 'a[/b]' is not safe",      # was a MarkupError traceback
        "value :smile: [bold]x[/bold]",
        "must match [A-Za-z_][A-Za-z0-9_]{0,62} " + "and a long tail " * 8,
    ])
    def test_message_is_printed_literally(self, capsys, message):
        set_json_errors(False)
        with pytest.raises(SystemExit) as exc:
            print_error(message)
        assert exc.value.code == 1
        assert f"Error: {message}" in capsys.readouterr().err


# ── Read-only pool ───────────────────────────────────────────────────────────


class TestReadOnlyPool:
    @staticmethod
    def _run(coro_fn):
        """Run in ONE event loop and close the pool in it (the pool is loop-bound)."""
        import asyncio

        async def wrapper():
            try:
                return await coro_fn()
            finally:
                await cli_db_module.close_cli_pool()

        return asyncio.run(wrapper())

    def test_write_through_cli_conn_fails_with_25006(self, seed):
        async def attempt():
            async with cli_db_module.get_cli_conn() as conn:
                await conn.execute(
                    "INSERT INTO schema_migration_log (table_name, ddl_statement, drift_type) "
                    "VALUES ('x', 'x', 'x')"
                )

        with pytest.raises(psycopg.Error) as excinfo:
            self._run(attempt)
        assert excinfo.value.sqlstate == "25006"

    @pytest.mark.parametrize("statement", [
        "CREATE TABLE cli_should_not_exist (id INT)",
        "UPDATE schema_migration_log SET status = status",
        "DELETE FROM dlq_ingestion_failures",
        "TRUNCATE ingestion_jobs",
    ])
    def test_other_writes_also_fail_with_25006(self, statement):
        async def attempt():
            async with cli_db_module.get_cli_conn() as conn:
                await conn.execute(statement)

        with pytest.raises(psycopg.Error) as excinfo:
            self._run(attempt)
        assert excinfo.value.sqlstate == "25006"

    def test_select_is_allowed(self):
        async def attempt():
            async with cli_db_module.get_cli_conn() as conn:
                cur = await conn.execute("SELECT 1")
                return (await cur.fetchone())[0]

        assert self._run(attempt) == 1

    def test_pool_uses_replica_dsn_and_read_only_option(self, monkeypatch):
        monkeypatch.setattr(settings, "replica_postgres_dsn", "postgresql+psycopg://u:p@h:1/d")
        assert cli_db_module._conninfo() == "postgresql://u:p@h:1/d"
        assert "default_transaction_read_only=on" in cli_db_module._READ_ONLY_OPTIONS
        monkeypatch.setattr(settings, "replica_postgres_dsn", None)
        assert cli_db_module._conninfo() == settings.postgres_dsn.replace(
            "postgresql+psycopg://", "postgresql://"
        )

    def test_unreachable_database_is_a_clean_error(self, monkeypatch):
        monkeypatch.setattr(settings, "replica_postgres_dsn", CLOSED_PORT_DSN)
        monkeypatch.setattr(cli_db_module, "_ACQUIRE_TIMEOUT_S", 1.0)
        result = invoke("system", "stats")
        err = assert_clean_error(result)
        assert "unreachable" in err
        assert "nopass" not in result.output


# ── schema ───────────────────────────────────────────────────────────────────


class TestSchemaShow:
    def test_table(self, seed):
        result = invoke("schema", "show", seed["table"])
        assert result.exit_code == 0
        assert seed["table"] in result.stdout
        assert "(3 rows)" in result.stdout
        for token in ("name", "varchar(20)", "numeric(18,4)", "timestamptz", "Nullable"):
            assert token in result.stdout

    def test_json_shape(self, seed):
        data = jsn("schema", "show", seed["table"])
        assert data["table"] == seed["table"]
        assert data["row_count"] == 3
        cols = {c["name"]: c for c in data["columns"]}
        assert list(cols) == ["id", "name", "amount", "shipped_at"]
        assert cols["name"] == {"name": "name", "type": "varchar(20)", "nullable": False, "default": None}
        assert cols["amount"]["type"] == "numeric(18,4)" and cols["amount"]["nullable"] is True
        assert cols["shipped_at"]["type"] == "timestamptz" and cols["shipped_at"]["default"]

    def test_unknown_table(self):
        err = assert_clean_error(invoke("schema", "show", "no_such_table_xyz"))
        assert "not found" in err

    def test_unknown_table_json_error(self):
        result = invoke("schema", "show", "no_such_table_xyz", "--json")
        assert "not found" in assert_clean_error(result, json_mode=True)
        assert result.stdout == ""

    @pytest.mark.parametrize("name", ["orders\n", 'a"b', "a;drop table x", "a b", ""])
    def test_invalid_name_rejected_before_any_query(self, name):
        err = assert_clean_error(invoke("schema", "show", name))
        assert "Invalid table name" in err

    def test_trailing_newline_rejected_json(self):
        result = invoke("schema", "show", "orders\n", "--json")
        assert "Invalid table name" in assert_clean_error(result, json_mode=True)

    def test_quiet(self, seed):
        result = invoke("schema", "show", seed["table"], "--quiet")
        assert result.exit_code == 0 and result.stdout == ""


class TestSchemaHistory:
    def test_table_newest_first(self, seed):
        result = invoke("schema", "history", seed["table"])
        assert result.exit_code == 0
        out = result.stdout
        assert "(3 entries)" in out
        assert out.index("ROLLED_BACK") < out.index("PENDING_REVIEW") < out.index("APPLIED")
        assert "metadata" in out  # DDL rendered

    def test_json_shape(self, seed):
        rows = jsn("schema", "history", seed["table"])
        assert [r["status"] for r in rows] == ["ROLLED_BACK", "PENDING_REVIEW", "APPLIED"]
        assert {"id", "applied_at", "table_name", "drift_type", "status", "ddl_statement",
                "llm_generated", "semantic_note", "reviewed_by"} <= set(rows[0])
        assert "T" in rows[0]["applied_at"]  # ISO-8601

    def test_limit(self, seed):
        rows = jsn("schema", "history", seed["table"], "--limit", "2")
        assert [r["status"] for r in rows] == ["ROLLED_BACK", "PENDING_REVIEW"]

    def test_bad_limit_is_usage_error(self, seed):
        assert invoke("schema", "history", seed["table"], "--limit", "0").exit_code == 2

    def test_no_history(self):
        result = invoke("schema", "history", "never_migrated_xyz")
        assert result.exit_code == 0 and "No migrations recorded" in result.stdout
        assert jsn("schema", "history", "never_migrated_xyz") == []

    def test_invalid_name(self):
        assert "Invalid table name" in assert_clean_error(invoke("schema", "history", "orders\n"))


class TestSchemaStale:
    def test_all(self, seed):
        rows = [r for r in jsn("schema", "stale") if r["table_name"] in (seed["table"], seed["other"])]
        assert {(r["table_name"], r["column_name"]) for r in rows} == {
            (seed["table"], "old_col"), (seed["other"], "other_old"),
        }
        assert {"table_name", "column_name", "absent_runs", "first_seen_at", "last_seen_at",
                "status"} <= set(rows[0])

    def test_table_filter(self, seed):
        rows = jsn("schema", "stale", "--table", seed["table"])
        assert [(r["table_name"], r["column_name"]) for r in rows] == [(seed["table"], "old_col")]

    def test_table_output(self, seed):
        result = invoke("schema", "stale", "--table", seed["table"])
        assert result.exit_code == 0 and "old_col" in result.stdout
        assert "live_col" not in result.stdout  # ACTIVE columns are not stale

    def test_empty(self):
        result = invoke("schema", "stale", "--table", "never_migrated_xyz")
        assert result.exit_code == 0 and "No stale column candidates" in result.stdout

    def test_invalid_table_filter(self):
        assert "Invalid table name" in assert_clean_error(invoke("schema", "stale", "--table", "x\n"))


# ── jobs ─────────────────────────────────────────────────────────────────────


class TestJobsList:
    def test_json_shape_and_order(self, jobs):
        rows = [r for r in jsn("jobs", "list", "--limit", "100") if r["id"] in jobs.values()]
        # newest first: run (5s) < crash (30s) < succ (2m) < fail (1h)
        assert [r["status"] for r in rows] == ["RUNNING", "CRASHED", "SUCCESS", "FAILED"]
        assert {"id", "source_id", "target_table", "status", "terminal_status", "enqueued_at",
                "started_at", "completed_at", "duration_s"} <= set(rows[0])
        succ = next(r for r in rows if r["status"] == "SUCCESS")
        assert succ["duration_s"] == pytest.approx(5.1, abs=0.01)
        assert next(r for r in rows if r["status"] == "RUNNING")["duration_s"] is None

    def test_table_output(self, jobs):
        result = invoke("jobs", "list")
        assert result.exit_code == 0
        for token in ("ID", "Source", "Status", "Duration", "Age", "SUCCESS", "RUNNING", "5.1s", "src_a"):
            assert token in result.stdout

    @pytest.mark.parametrize("status", ["SUCCESS", "RUNNING", "FAILED", "CRASHED"])
    def test_status_filter(self, jobs, status):
        rows = jsn("jobs", "list", "--status", status)
        assert {r["status"] for r in rows} == {status}
        assert jobs[{"SUCCESS": "succ", "RUNNING": "run", "FAILED": "fail",
                            "CRASHED": "crash"}[status]] in {r["id"] for r in rows}

    def test_status_is_case_insensitive(self, jobs):
        assert {r["status"] for r in jsn("jobs", "list", "--status", "running")} == {"RUNNING"}

    def test_status_all(self, jobs):
        got = {r["id"] for r in jsn("jobs", "list", "--status", "ALL", "--limit", "100")}
        assert set(jobs.values()) <= got

    def test_pending_filter_has_no_seed(self, jobs):
        assert not [r for r in jsn("jobs", "list", "--status", "PENDING") if r["id"] in jobs.values()]

    def test_limit(self, jobs):
        assert len(jsn("jobs", "list", "--limit", "2")) == 2

    def test_invalid_status(self):
        err = assert_clean_error(invoke("jobs", "list", "--status", "BOGUS"))
        assert "Invalid --status" in err
        result = invoke("jobs", "list", "--status", "BOGUS", "--json")
        assert "Invalid --status" in assert_clean_error(result, json_mode=True)

    def test_empty_table_says_no_jobs_yet(self):
        with psycopg.connect(TEST_DSN) as conn:
            if conn.execute("SELECT COUNT(*) FROM ingestion_jobs").fetchone()[0]:
                pytest.skip("ingestion_jobs is not empty in the test database")
        result = invoke("jobs", "list")
        assert result.exit_code == 0 and "No jobs yet" in result.stdout
        assert jsn("jobs", "list") == []

    def test_empty_with_status_filter(self):
        result = invoke("jobs", "list", "--status", "PENDING")
        assert result.exit_code == 0
        assert "No PENDING jobs" in result.stdout or "PENDING" in result.stdout

    def test_missing_table_falls_back_gracefully(self, monkeypatch):
        """ingestion_jobs absent → dim message, exit 0 (not an error)."""
        import psycopg.errors

        from app.cli.commands import jobs as jobs_cmd

        async def boom(*_a, **_k):
            raise psycopg.errors.UndefinedTable('relation "ingestion_jobs" does not exist')

        monkeypatch.setattr(jobs_cmd, "fetch_all", boom)
        result = invoke("jobs", "list")
        assert result.exit_code == 0
        assert "not yet created" in result.stdout
        assert jsn("jobs", "list") == []


class TestJobsInspect:
    def test_json_full_record(self, jobs):
        job = jsn("jobs", "inspect", jobs["succ"])
        assert job["id"] == jobs["succ"]
        assert job["status"] == "SUCCESS" and job["terminal_status"] == "SUCCESS"
        assert job["worker_id"] == "worker-0"
        assert job["raw_payload"] == {"a": 1}
        assert job["result"] == {"lines": list(range(30))}  # --json is not truncated
        assert job["duration_s"] == pytest.approx(5.1, abs=0.01)

    def test_panel(self, jobs):
        result = invoke("jobs", "inspect", jobs["succ"])
        assert result.exit_code == 0
        for field in ("source_id", "target_table", "terminal_status", "terminal_reason",
                      "enqueued_at", "started_at", "completed_at", "worker_id", "result"):
            assert field in result.stdout
        assert "more lines" in result.stdout  # result is collapsed

    def test_terminal_reason_verbatim_dlq_write_failed(self, jobs):
        out = invoke("jobs", "inspect", jobs["fail"]).stdout
        assert "DLQ_WRITE_FAILED: boom" in out
        assert jsn("jobs", "inspect", jobs["fail"])["terminal_reason"] == "DLQ_WRITE_FAILED: boom"

    def test_terminal_reason_verbatim_circuit_open(self, jobs):
        assert "LLM_CIRCUIT_OPEN" in invoke("jobs", "inspect", jobs["crash"]).stdout

    def test_unique_prefix(self, jobs):
        prefix = jobs["run"][:-1]
        assert jsn("jobs", "inspect", prefix)["id"] == jobs["run"]

    def test_ambiguous_prefix(self, jobs):
        prefix = jobs["run"].rsplit("-", 1)[0]  # shared by all four seeded jobs
        assert "ambiguous" in assert_clean_error(invoke("jobs", "inspect", prefix))

    def test_unknown_id(self):
        err = assert_clean_error(invoke("jobs", "inspect", "does-not-exist"))
        assert "Job not found" in err
        result = invoke("jobs", "inspect", "does-not-exist", "--json")
        assert "Job not found" in assert_clean_error(result, json_mode=True)

    def test_like_wildcards_are_not_expanded(self, jobs):
        assert "Job not found" in assert_clean_error(invoke("jobs", "inspect", "%%%%%"))
        assert "Job not found" in assert_clean_error(invoke("jobs", "inspect", "clit____"))


# ── migrations ───────────────────────────────────────────────────────────────


class TestMigrations:
    def _mine(self, rows, seed):
        return [r for r in rows if r["table_name"] == seed["table"]]

    def test_default_is_pending_review(self, seed):
        rows = self._mine(jsn("migrations", "list"), seed)
        assert [r["status"] for r in rows] == ["PENDING_REVIEW"]
        assert "metadata" in rows[0]["ddl_statement"]
        assert {"id", "applied_at", "table_name", "drift_type", "status", "ddl_statement",
                "llm_generated", "semantic_note", "reviewed_by"} <= set(rows[0])

    def test_status_all(self, seed):
        rows = self._mine(jsn("migrations", "list", "--status", "ALL"), seed)
        assert {r["status"] for r in rows} == {"APPLIED", "PENDING_REVIEW", "ROLLED_BACK"}

    @pytest.mark.parametrize("status", ["APPLIED", "ROLLED_BACK", "applied"])
    def test_status_filter(self, seed, status):
        rows = self._mine(jsn("migrations", "list", "--status", status), seed)
        assert [r["status"] for r in rows] == [status.upper()]

    def test_table_output(self, seed):
        result = invoke("migrations", "list")
        assert result.exit_code == 0
        for token in ("PENDING_REVIEW", "LLM_GENERATED", seed["table"], "Drift type"):
            assert token in result.stdout
        assert "ROLLED_BACK" not in result.stdout

    def test_invalid_status(self):
        assert "Invalid --status" in assert_clean_error(invoke("migrations", "list", "--status", "nope"))


# ── dlq ──────────────────────────────────────────────────────────────────────


class TestDlq:
    def _mine(self, rows, seed):
        return [r for r in rows if r["target_table"] in (seed["table"], seed["other"])]

    def test_default_unresolved(self, seed):
        rows = self._mine(jsn("dlq", "list"), seed)
        assert {r["id"] for r in rows} == {seed["dlq"]["open"], seed["dlq"]["other"]}
        assert all(r["resolved"] is False for r in rows)
        assert {"id", "failed_at", "target_table", "failure_reason", "retry_count",
                "resolved"} <= set(rows[0])

    def test_all_includes_resolved(self, seed):
        rows = self._mine(jsn("dlq", "list", "--all"), seed)
        assert {r["id"] for r in rows} == set(seed["dlq"].values())

    def test_table_filter(self, seed):
        rows = jsn("dlq", "list", "--table", seed["table"])
        assert {r["id"] for r in rows} == {seed["dlq"]["open"]}
        rows = jsn("dlq", "list", "--all", "--table", seed["table"])
        assert {r["id"] for r in rows} == {seed["dlq"]["open"], seed["dlq"]["done"]}

    def test_table_output(self, seed):
        result = invoke("dlq", "list", "--table", seed["table"])
        assert result.exit_code == 0
        for token in ("TYPE_CONFLICT", "Reason", "Retries", str(seed["dlq"]["open"])):
            assert token in result.stdout
        assert "MAX_RETRIES_EXCEEDED" not in result.stdout

    def test_empty(self):
        result = invoke("dlq", "list", "--table", "never_migrated_xyz")
        assert result.exit_code == 0 and "No unresolved DLQ entries" in result.stdout

    @pytest.mark.parametrize("name", ["orders\n", "a;b", 'a"b'])
    def test_invalid_table_filter(self, name):
        assert "Invalid table name" in assert_clean_error(invoke("dlq", "list", "--table", name))

    def test_inspect_json_full(self, seed):
        row = jsn("dlq", "inspect", str(seed["dlq"]["open"]))
        assert row["failure_reason"] == "TYPE_CONFLICT"
        assert row["pg_error_message"] == "boom"
        assert len(row["pg_traceback"].splitlines()) == 7  # --json is not truncated
        assert row["raw_payload"] == {"k": "v"}
        assert row["last_attempted_sql"].startswith("INSERT INTO")
        assert {"id", "failed_at", "target_table", "failure_reason", "pg_error_message",
                "pg_traceback", "retry_count", "last_attempted_sql", "raw_payload",
                "rag_context_used", "resolved"} == set(row)

    def test_inspect_panel_truncates_traceback_to_3_lines(self, seed):
        out = invoke("dlq", "inspect", str(seed["dlq"]["open"])).stdout
        assert 'line 3, in f3' in out and 'line 4, in f4' not in out
        assert "(4 more lines)" in out
        assert "INSERT" in out and "last_attempted_sql" in out
        assert "TYPE_CONFLICT" in out

    def test_inspect_unknown_id(self):
        err = assert_clean_error(invoke("dlq", "inspect", "999999999"))
        assert "not found" in err
        result = invoke("dlq", "inspect", "999999999", "--json")
        assert "not found" in assert_clean_error(result, json_mode=True)

    def test_inspect_non_integer_id_is_usage_error(self):
        assert invoke("dlq", "inspect", "abc").exit_code == 2


# ── system stats ─────────────────────────────────────────────────────────────


class TestSystemStats:
    KEYS = {"total_tables", "total_migrations", "pending_review_count", "dlq_count",
            "vector_memory_count", "semantic_graph_entries", "stale_column_candidates"}

    def test_json_keys_match_dashboard(self):
        data = jsn("system", "stats")
        assert set(data) == self.KEYS
        assert all(isinstance(v, int) for v in data.values())

    def test_counts_move_with_seeded_rows(self):
        """Delta between the stats before and after seeding (other tests' rows don't matter)."""
        before = jsn("system", "stats")
        tag = uuid.uuid4().hex[:8]
        table = f"cli_s_{tag}"
        conn = psycopg.connect(TEST_DSN, autocommit=True)
        try:
            conn.execute(f'CREATE TABLE "{table}" (id INT)')
            conn.execute(
                "INSERT INTO schema_migration_log (table_name, ddl_statement, drift_type, status) "
                "VALUES (%s, 'x', 'T', 'PENDING_REVIEW'), (%s, 'x', 'T', 'APPLIED')", (table, table))
            conn.execute(
                "INSERT INTO dlq_ingestion_failures (target_table, raw_payload, failure_reason) "
                "VALUES (%s, '{}'::jsonb, 'X')", (table,))
            conn.execute(
                "INSERT INTO column_presence_log (table_name, column_name, status) "
                "VALUES (%s, 'c', 'STALE_COLUMN_CANDIDATE')", (table,))
            after = jsn("system", "stats")
        finally:
            conn.execute(f'DROP TABLE IF EXISTS "{table}"')
            conn.execute("DELETE FROM schema_migration_log WHERE table_name = %s", (table,))
            conn.execute("DELETE FROM dlq_ingestion_failures WHERE target_table = %s", (table,))
            conn.execute("DELETE FROM column_presence_log WHERE table_name = %s", (table,))
            conn.close()
        assert after["total_tables"] == before["total_tables"] + 1
        assert after["total_migrations"] == before["total_migrations"] + 2
        assert after["pending_review_count"] == before["pending_review_count"] + 1
        assert after["dlq_count"] == before["dlq_count"] + 1
        assert after["stale_column_candidates"] == before["stale_column_candidates"] + 1
        assert after["vector_memory_count"] == before["vector_memory_count"]

    def test_system_tables_not_counted_as_user_tables(self):
        with psycopg.connect(TEST_DSN) as conn:
            expected = conn.execute(
                """SELECT COUNT(*) FROM information_schema.tables
                   WHERE table_schema = 'public' AND table_type = 'BASE TABLE'
                     AND table_name NOT IN ('schema_migration_log', 'dlq_ingestion_failures',
                         'column_presence_log', 'vector_drift_memory', 'vector_semantic_graph',
                         'analysis_sessions', 'ingestion_jobs', 'ingestion_job_writes')"""
            ).fetchone()[0]
        assert jsn("system", "stats")["total_tables"] == expected

    def test_table_output_labels(self):
        result = invoke("system", "stats")
        assert result.exit_code == 0
        for label in ("System Statistics", "User tables", "Total migrations", "Pending review",
                      "DLQ records", "Vector memory", "Semantic graph", "Stale columns"):
            assert label in result.stdout

    def test_highlighting_amber_and_red(self, monkeypatch):
        """Non-zero pending / stale are amber (yellow), DLQ red; zero stays plain."""
        import contextlib
        import io
        import re

        from rich.console import Console
        from rich.theme import Theme

        from app.cli import output
        from app.cli.commands import system as system_cmd

        values = {"total_tables": 1, "total_migrations": 4, "pending_review_count": 2,
                  "dlq_count": 3, "vector_memory_count": 0, "semantic_graph_entries": 0,
                  "stale_column_candidates": 0}
        by_query = {q: k for k, q, _ in system_cmd._STATS_QUERIES}

        class FakeCur:
            def __init__(self, v):
                self.v = v

            async def fetchone(self):
                return (self.v,)

        class FakeConn:
            async def execute(self, query, params=()):
                return FakeCur(values[by_query[query]])

        @contextlib.asynccontextmanager
        async def fake_conn():
            yield FakeConn()

        buf = io.StringIO()
        forced = Console(file=buf, force_terminal=True, color_system="standard", width=100,
                         theme=Theme({"warning": "bold yellow", "error": "bold red"}))
        monkeypatch.setattr(cli_db_module, "get_cli_conn", fake_conn)
        monkeypatch.setattr(output, "console", forced)
        assert invoke("system", "stats").exit_code == 0
        out = buf.getvalue()
        assert re.search(r"\x1b\[1;33m\s*2\s*\x1b", out)   # pending review → amber
        assert re.search(r"\x1b\[1;31m\s*3\s*\x1b", out)   # DLQ → red
        # zero counts (stale columns) carry no colour code
        stale_line = next(line for line in out.splitlines() if "Stale columns" in line)
        assert "\x1b[1;33m" not in stale_line and "\x1b[1;31m" not in stale_line

    def test_quiet(self):
        result = invoke("system", "stats", "--quiet")
        assert result.exit_code == 0 and result.stdout == ""


# ── system circuit-breakers ──────────────────────────────────────────────────


@pytest.fixture
def breakers_db15():
    r = redis_sync.Redis.from_url(TEST_REDIS_URL, decode_responses=True)
    r.set("circuit:groq:state", "OPEN")
    r.set("circuit:groq:failure_count", 5)
    r.set("circuit:gemini_llm:state", "HALF_OPEN")
    r.set("circuit:gemini_llm:failure_count", 1)
    # gemini_embedding: no keys at all → CLOSED (never tripped)
    yield r
    r.close()


class TestCircuitBreakers:
    def test_json_open_half_open_and_missing(self, breakers_db15):
        rows = {r["provider"]: r for r in jsn("system", "circuit-breakers")}
        assert list(rows) == ["groq", "gemini_llm", "gemini_embedding"]
        assert rows["groq"] == {"provider": "groq", "state": "OPEN", "failures": 5,
                                "window_s": settings.circuit_window_s, "configured": True,
                                "never_tripped": False}
        assert rows["gemini_llm"]["state"] == "HALF_OPEN" and rows["gemini_llm"]["failures"] == 1
        emb = rows["gemini_embedding"]
        assert emb["state"] == "CLOSED" and emb["failures"] == 0 and emb["never_tripped"] is True

    def test_provider_names_match_the_breaker(self):
        from app.resilience.circuit_breaker import PROVIDERS

        assert PROVIDERS == ("groq", "gemini_llm", "gemini_embedding")
        assert [r["provider"] for r in jsn("system", "circuit-breakers")] == list(PROVIDERS)

    def test_table_rendering(self, breakers_db15):
        result = invoke("system", "circuit-breakers")
        assert result.exit_code == 0
        out = result.stdout
        for token in ("Circuit Breakers", "Provider", "State", "Failures", "Window", "groq", "OPEN",
                      "gemini_llm", "HALF_OPEN", "gemini_embedding", "CLOSED", "(never tripped)",
                      f"{settings.circuit_window_s}s"):
            assert token in out
        assert "gemini_embed " not in out  # the spec's wrong name

    def test_window_comes_from_settings(self, breakers_db15, monkeypatch):
        monkeypatch.setattr(settings, "circuit_window_s", 123)
        assert {r["window_s"] for r in jsn("system", "circuit-breakers")} == {123}
        assert "123s" in invoke("system", "circuit-breakers").stdout

    def test_closed_with_explicit_state_is_not_never_tripped(self, breakers_db15):
        breakers_db15.set("circuit:gemini_embedding:state", "CLOSED")
        rows = {r["provider"]: r for r in jsn("system", "circuit-breakers")}
        assert rows["gemini_embedding"]["never_tripped"] is False

    def test_redis_unreachable_is_not_configured_exit_0(self, monkeypatch):
        monkeypatch.setattr(settings, "redis_url", CLOSED_REDIS_URL)
        result = invoke("system", "circuit-breakers")
        assert result.exit_code == 0
        assert result.stdout.count("not configured") == 3
        assert "Traceback" not in result.output
        rows = jsn("system", "circuit-breakers")
        assert [r["provider"] for r in rows] == ["groq", "gemini_llm", "gemini_embedding"]
        assert all(r["configured"] is False and r["state"] is None for r in rows)

    def test_empty_redis_url_is_not_configured(self, monkeypatch):
        monkeypatch.setattr(settings, "redis_url", "")
        assert all(r["configured"] is False for r in jsn("system", "circuit-breakers"))

    def test_only_get_commands_are_issued(self, breakers_db15, monkeypatch):
        """The command is read-only: it never calls a Redis write method."""
        import redis.asyncio as aioredis

        calls = []
        original = aioredis.Redis.execute_command

        async def spy(self, *args, **kwargs):
            calls.append(str(args[0]).upper())
            return await original(self, *args, **kwargs)

        monkeypatch.setattr(aioredis.Redis, "execute_command", spy)
        assert invoke("system", "circuit-breakers", "--json").exit_code == 0
        assert calls and set(calls) == {"GET"}


# ── --json errors go to stderr ───────────────────────────────────────────────


class TestJsonErrors:
    def test_error_shape(self):
        result = invoke("schema", "show", "bad name", "--json")
        assert result.exit_code == 1
        assert result.stdout == ""
        payload = json.loads(result.stderr)
        assert set(payload) == {"error"} and "Invalid table name" in payload["error"]

    def test_flag_does_not_leak_into_next_invocation(self):
        invoke("schema", "show", "bad name", "--json")
        result = invoke("schema", "show", "bad name")
        assert result.exit_code == 1
        with pytest.raises(json.JSONDecodeError):
            json.loads(result.stderr)
        assert "Error:" in result.stderr

    def test_db_error_json(self, monkeypatch):
        monkeypatch.setattr(settings, "replica_postgres_dsn", CLOSED_PORT_DSN)
        monkeypatch.setattr(cli_db_module, "_ACQUIRE_TIMEOUT_S", 1.0)
        result = invoke("dlq", "list", "--json")
        assert "unreachable" in assert_clean_error(result, json_mode=True)


# ── command tree ─────────────────────────────────────────────────────────────


class TestCommandTree:
    @pytest.mark.parametrize("args", [
        ("schema", "show", "--help"), ("schema", "history", "--help"), ("schema", "stale", "--help"),
        ("jobs", "list", "--help"), ("jobs", "inspect", "--help"),
        ("migrations", "list", "--help"), ("dlq", "list", "--help"), ("dlq", "inspect", "--help"),
        ("system", "stats", "--help"), ("system", "circuit-breakers", "--help"),
    ])
    def test_help_lists_json_and_quiet(self, args):
        result = invoke(*args)
        assert result.exit_code == 0
        assert "--json" in result.stdout and "--quiet" in result.stdout

    def test_aliases(self, seed, jobs):
        assert jsn("s", "show", seed["table"])["row_count"] == 3
        assert "src_a" in {r["source_id"] for r in jsn("j", "list")}
        assert set(jsn("sys", "stats")) == TestSystemStats.KEYS


# ── Narrow terminals (under 80 columns) ──────────────────────────────────────


def narrow(monkeypatch, *args: str, width: int = 60) -> str:
    monkeypatch.setenv("COLUMNS", str(width))
    result = invoke(*args)
    assert result.exit_code == 0, result.output
    assert max(len(line) for line in result.stdout.splitlines()) <= width, result.stdout
    return result.stdout


def fields(out: str) -> list[tuple[str, str]]:
    """(label, value) of every boxed line."""
    lines = [line[2:-1].rstrip() for line in out.splitlines() if line.startswith("│")]
    # A wrapped value's continuation lines have no label.
    return [(line.split("  ")[0], line.split("  ", 1)[-1].strip()) for line in lines]


class TestNarrow:
    def test_schema_show_is_one_field_per_line(self, seed, monkeypatch):
        got = fields(narrow(monkeypatch, "schema", "show", seed["table"]))
        assert got[:4] == [("Column", "id"), ("Type", "bigint"), ("Nullable", "NO"),
                           ("Default", got[3][1])]
        assert [v for k, v in got if k == "Column"] == ["id", "name", "amount", "shipped_at"]

    def test_jobs_list(self, jobs, monkeypatch):
        got = fields(narrow(monkeypatch, "jobs", "list"))
        labels = ["ID", "Source", "Table", "Status", "Duration", "Age"]
        assert [k for k, _ in got] == labels * 4
        assert ("Status", "CRASHED") in got

    def test_dlq_list(self, seed, monkeypatch):
        got = fields(narrow(monkeypatch, "dlq", "list", "--table", seed["table"], "--all"))
        assert [k for k, _ in got] == ["ID", "Table", "Reason", "Retries", "Age", "Resolved"] * 2
        assert ("Reason", "TYPE_CONFLICT") in got

    def test_schema_stale(self, seed, monkeypatch):
        got = fields(narrow(monkeypatch, "schema", "stale", "--table", seed["table"]))
        assert ("Column", "old_col") in got and ("Absent runs", "120") in got

    def test_migrations_list(self, seed, monkeypatch):
        out = narrow(monkeypatch, "migrations", "list", "--status", "ALL")
        assert [k for k, _ in fields(out)][:6] == ["ID", "Table", "Drift type", "Status", "Age", "DDL"]

    def test_system_health(self, monkeypatch):
        monkeypatch.setattr(settings, "replica_postgres_dsn", CLOSED_PORT_DSN)
        monkeypatch.setattr(cli_db_module, "_ACQUIRE_TIMEOUT_S", 1.0)
        monkeypatch.setenv("COLUMNS", "60")
        result = invoke("system", "health")
        assert result.exit_code == 1
        assert [k for k, _ in fields(result.stdout) if k] == ["API", "Database", "Redis"]

    def test_system_stats_and_breakers(self, monkeypatch):
        assert ("DLQ records" in dict(fields(narrow(monkeypatch, "system", "stats"))))
        got = fields(narrow(monkeypatch, "system", "circuit-breakers"))
        assert [k for k, _ in got][:4] == ["Provider", "State", "Failures", "Window"]

    def test_80_columns_is_still_a_table(self, seed, monkeypatch):
        out = narrow(monkeypatch, "schema", "show", seed["table"], width=80)
        header = next(line for line in out.splitlines() if "Column" in line)
        assert "Type" in header and "Nullable" in header

    def test_inspect_keeps_long_words_whole(self, seed, monkeypatch):
        long_name = "c" * 90
        with psycopg.connect(TEST_DSN, autocommit=True) as conn:
            row_id = conn.execute(
                "INSERT INTO dlq_ingestion_failures "
                "(target_table, raw_payload, failure_reason, pg_error_message) "
                "VALUES (%s, '{}', 'TYPE_CONFLICT', %s) RETURNING id",
                (seed["table"], long_name),
            ).fetchone()[0]
            try:
                out = narrow(monkeypatch, "dlq", "inspect", str(row_id))
                assert long_name in "".join(out.replace("│", "").split())
            finally:
                conn.execute("DELETE FROM dlq_ingestion_failures WHERE id = %s", (row_id,))


# ── Statements are shown whole ───────────────────────────────────────────────


@pytest.fixture
def long_statement():
    """One migration and one DLQ entry with a long statement, in their own table."""
    table = f"cli_s_{uuid.uuid4().hex[:8]}"
    names = ", ".join(f"col_{i}" for i in range(30))
    statement = f'INSERT INTO "{table}" ({names}) VALUES (\'{"v" * 150}\') -- END_OF_SQL'
    conn = psycopg.connect(TEST_DSN, autocommit=True)
    try:
        conn.execute(
            "INSERT INTO schema_migration_log (table_name, ddl_statement, drift_type) "
            "VALUES (%s, %s, 'LLM_GENERATED')", (table, statement),
        )
        dlq_id = conn.execute(
            "INSERT INTO dlq_ingestion_failures "
            "(target_table, raw_payload, failure_reason, last_attempted_sql) "
            "VALUES (%s, '{}', 'TYPE_CONFLICT', %s) RETURNING id", (table, statement),
        ).fetchone()[0]
        yield table, dlq_id, statement
    finally:
        conn.execute("DELETE FROM schema_migration_log WHERE table_name = %s", (table,))
        conn.execute("DELETE FROM dlq_ingestion_failures WHERE target_table = %s", (table,))
        conn.close()


class TestWholeStatement:
    @pytest.mark.parametrize("width", [37, 60, 80, 200])
    @pytest.mark.parametrize("command", ["history", "inspect"])
    def test_nothing_is_dropped_where_it_wraps(self, long_statement, monkeypatch, command, width):
        table, dlq_id, statement = long_statement
        monkeypatch.setenv("COLUMNS", str(width))
        args = ("schema", "history", table) if command == "history" else ("dlq", "inspect", str(dlq_id))
        result = invoke(*args)
        assert result.exit_code == 0, result.output
        # The panel's border characters and all white space aside.
        squeezed = "".join(result.stdout.replace("│", "").split())
        assert "".join(statement.split()) in squeezed

"""
tests/test_schema_cache.py
──────────────────────────
Tests for the Redis schema cache (plan.md Phase 5, § Layer 6).

The node tests run the real connection pool against ``etl_test`` so commits and
rollbacks behave as in the worker.  Redis is DB 15 (autouse ``_isolate_redis``).
"""

from __future__ import annotations

import ast
import asyncio
import json
from pathlib import Path
from uuid import uuid4

import psycopg
import pytest
import pytest_asyncio

from app import cache
from app.agent.rule_engine import DDLProposal
from app.cache import get_redis, schema_cache
from app.cache.schema_cache import get_schema, invalidate_schema, schema_key, set_schema
from app.config import settings
from app.execution.insert_builder import InsertStatement, build_insert
from app.execution.query_runner import InsertExecutionError, execute_insert
from app.graph.nodes import execution_node as execution_module
from app.graph.nodes import inspector_node as inspector_module
from app.inspector.drift import DriftItem, DriftType
from app.semantic.semantic_graph import get_graph_hints

from tests.conftest import _SYSTEM_TABLE_DDLS, TEST_DSN
from tests.test_infra import pools  # noqa: F401 — fixture

# Nothing listens here: every Redis command is refused.
_DEAD_REDIS_URL = "redis://localhost:1/15"

_BOOTSTRAP_COLUMNS = {"id": "bigint", "ingested_at": "timestamp with time zone"}
_POISON = {"id": "bigint", "no_such_column": "text"}


# ═══════════════════════════════════════════════════════════════════════════════
# Fixtures and helpers
# ═══════════════════════════════════════════════════════════════════════════════

@pytest_asyncio.fixture
async def observer():
    """A separate autocommit connection: it sees only committed state."""
    conn = await psycopg.AsyncConnection.connect(TEST_DSN, autocommit=True)
    for ddl in _SYSTEM_TABLE_DDLS:
        await conn.execute(ddl)
    try:
        yield conn
    finally:
        await conn.close()


@pytest_asyncio.fixture
async def make_name(observer):
    """Return unique table names; drop the tables and their log rows afterwards."""
    names: list[str] = []

    def _make() -> str:
        names.append(f"scache_{uuid4().hex[:10]}")
        return names[-1]

    yield _make

    for name in names:
        await observer.execute(f"DROP TABLE IF EXISTS {name} CASCADE")
        await observer.execute("DELETE FROM column_presence_log WHERE table_name = %s", (name,))
        await observer.execute("DELETE FROM schema_migration_log WHERE table_name = %s", (name,))


async def _create(observer, name: str, extra: str = "") -> None:
    await observer.execute(
        f"CREATE TABLE {name} (id BIGSERIAL PRIMARY KEY, "
        f"ingested_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP{extra})"
    )


async def _live_columns(conn, name: str) -> list[str]:
    cur = await conn.execute(
        "SELECT column_name FROM information_schema.columns "
        "WHERE table_schema = 'public' AND table_name = %s ORDER BY ordinal_position",
        (name,),
    )
    return [row[0] for row in await cur.fetchall()]


def _add_column(table: str, column: str, pg_type: str = "TEXT") -> DDLProposal:
    return DDLProposal(
        ddl_statement=f"ALTER TABLE {table} ADD COLUMN {column} {pg_type}",
        drift_type_label="NEW_SCALAR",
        llm_generated=False,
        requires_human_review=False,
        column_name=column,
        target_table=table,
    )


def _kill_redis(monkeypatch) -> None:
    monkeypatch.setattr(settings, "redis_url", _DEAD_REDIS_URL)
    monkeypatch.setattr(cache, "_client", None)


class _CountingConn:
    """Wraps a connection and records per-table information_schema lookups."""

    def __init__(self, conn):
        self._conn = conn
        self.lookups: list[str] = []

    async def execute(self, query, params=None):
        if "information_schema.columns" in query:
            self.lookups.append(params[0])
        return await self._conn.execute(query, params)


def _fk_items(table: str) -> list[DriftItem]:
    return [DriftItem(f"{table}_id", DriftType.NEW_SCALAR, "BIGINT", None, "1")]


def _related(hints) -> set[str]:
    return {h.related_table for h in hints}


# ═══════════════════════════════════════════════════════════════════════════════
# schema_cache.py
# ═══════════════════════════════════════════════════════════════════════════════

class TestSchemaCacheModule:

    async def test_round_trip_with_ttl(self):
        assert await get_schema("orders") is None

        await set_schema("orders", _BOOTSTRAP_COLUMNS)

        assert await get_schema("orders") == _BOOTSTRAP_COLUMNS
        assert schema_key("orders") == "schema_cache:orders"
        assert settings.schema_cache_ttl_s == 30
        assert 0 < await get_redis().ttl("schema_cache:orders") <= 30

    async def test_empty_map_is_not_stored(self):
        await set_schema("ghost", {})
        assert await get_redis().exists(schema_key("ghost")) == 0

    @pytest.mark.parametrize(
        "raw", ["not json", "[1]", "{}", "null", '"id"', '{"id": 1}']
    )
    async def test_bad_value_is_a_miss(self, raw):
        await get_redis().set(schema_key("orders"), raw)
        assert await get_schema("orders") is None

    async def test_wrong_redis_type_is_a_miss_and_is_overwritten(self):
        await get_redis().hset(schema_key("orders"), "id", "bigint")
        assert await get_schema("orders") is None

        await set_schema("orders", _BOOTSTRAP_COLUMNS)
        assert await get_schema("orders") == _BOOTSTRAP_COLUMNS

    async def test_invalidate_removes_the_unquoted_spelling(self):
        await set_schema("orders", _BOOTSTRAP_COLUMNS)
        await set_schema("users", _BOOTSTRAP_COLUMNS)

        await invalidate_schema("Orders", "users")

        assert await get_schema("orders") is None
        assert await get_schema("users") is None

    async def test_redis_down_never_raises(self, monkeypatch):
        _kill_redis(monkeypatch)

        assert await get_schema("orders") is None
        await set_schema("orders", _BOOTSTRAP_COLUMNS)
        await invalidate_schema("orders")

    async def test_hung_redis_is_bounded(self, monkeypatch):
        class _Hung:
            async def _hang(self, *args, **kwargs):
                await asyncio.sleep(30)

            get = set = delete = _hang

        monkeypatch.setattr(schema_cache, "get_redis", lambda: _Hung())
        monkeypatch.setattr(schema_cache, "REDIS_OP_TIMEOUT_S", 0.05)

        async with asyncio.timeout(2):
            assert await get_schema("orders") is None
            await set_schema("orders", _BOOTSTRAP_COLUMNS)
            await invalidate_schema("orders")


# ═══════════════════════════════════════════════════════════════════════════════
# Semantic layer — the only reader
# ═══════════════════════════════════════════════════════════════════════════════

class TestSemanticReader:

    async def test_miss_then_hit(self, observer, make_name):
        related = make_name()
        await _create(observer, related)
        conn = _CountingConn(observer)

        first = await get_graph_hints("orders", _fk_items(related), conn)

        assert related in conn.lookups
        assert await get_schema(related) == _BOOTSTRAP_COLUMNS

        conn.lookups.clear()
        second = await get_graph_hints("orders", _fk_items(related), conn)

        assert related not in conn.lookups, "second lookup should be served by the cache"
        assert _related(first) == _related(second) == {related}

    async def test_missing_table_is_not_cached(self, observer):
        conn = _CountingConn(observer)

        await get_graph_hints("orders", _fk_items("nothing_here"), conn)
        await get_graph_hints("orders", _fk_items("nothing_here"), conn)

        assert conn.lookups.count("nothing_here") == 2
        assert await get_redis().keys("schema_cache:*") == []

    @pytest.mark.parametrize("breakage", ["redis_down", "bad_value"])
    async def test_reads_the_database_when_the_cache_is_unusable(
        self, observer, make_name, monkeypatch, breakage
    ):
        related = make_name()
        await _create(observer, related)
        if breakage == "redis_down":
            _kill_redis(monkeypatch)
        else:
            await get_redis().set(schema_key(related), "{broken")

        hints = await get_graph_hints("orders", _fk_items(related), observer)

        assert _related(hints) == {related}


# ═══════════════════════════════════════════════════════════════════════════════
# inspector_node — writes after commit, never reads
# ═══════════════════════════════════════════════════════════════════════════════

class TestInspectorWrites:

    async def test_writes_only_after_the_commit(
        self, pools, observer, make_name, monkeypatch
    ):
        table = make_name()
        visible_at_write: list[list[str]] = []

        async def _spy(name, columns):
            visible_at_write.append(await _live_columns(observer, name))
            await set_schema(name, columns)

        monkeypatch.setattr(inspector_module, "set_schema", _spy)

        await inspector_module.inspector_node(
            {"payload": {"name": "a"}, "target_table": table}
        )

        assert visible_at_write == [["id", "ingested_at"]]
        assert await get_schema(table) == _BOOTSTRAP_COLUMNS

    async def test_rollback_leaves_no_entry(
        self, pools, observer, make_name, monkeypatch
    ):
        table = make_name()

        async def _boom(*args, **kwargs):
            raise RuntimeError("presence update failed")

        monkeypatch.setattr(inspector_module, "update_presence", _boom)

        with pytest.raises(RuntimeError):
            await inspector_module.inspector_node(
                {"payload": {"name": "a"}, "target_table": table}
            )

        assert await _live_columns(observer, table) == [], "bootstrap should roll back"
        assert await get_redis().exists(schema_key(table)) == 0

    async def test_ignores_the_cache_and_replaces_it(self, pools, observer, make_name):
        table = make_name()
        await _create(observer, table)
        await set_schema(table, _POISON)

        state = await inspector_module.inspector_node(
            {"payload": {"no_such_column": "a"}, "target_table": table}
        )

        [item] = state["drift_report"].drift_items
        assert item.drift_type == DriftType.NEW_SCALAR
        assert await get_schema(table) == _BOOTSTRAP_COLUMNS

    async def test_redis_down(self, pools, observer, make_name, monkeypatch):
        table = make_name()
        _kill_redis(monkeypatch)

        state = await inspector_module.inspector_node(
            {"payload": {"name": "a"}, "target_table": table}
        )

        assert state["drift_report"].has_drift
        assert await _live_columns(observer, table) == ["id", "ingested_at"]


# ═══════════════════════════════════════════════════════════════════════════════
# execution_node — invalidates after committed DDL
# ═══════════════════════════════════════════════════════════════════════════════

class TestExecutionInvalidates:

    async def test_after_ddl_commits(self, pools, observer, make_name, monkeypatch):
        table = make_name()
        await _create(observer, table)
        await set_schema(table, _BOOTSTRAP_COLUMNS)
        visible_at_invalidation: list[list[str]] = []

        async def _spy(*names):
            visible_at_invalidation.append(await _live_columns(observer, table))
            await invalidate_schema(*names)

        monkeypatch.setattr(execution_module, "invalidate_schema", _spy)

        result = await execution_module.execution_node(
            {
                "payload": {"name": "a"},
                "target_table": table,
                "ddl_proposal": [_add_column(table, "name")],
            }
        )

        assert result["execution_error"] is None
        assert visible_at_invalidation == [["id", "ingested_at", "name"]]
        assert await get_schema(table) is None

    async def test_after_a_partial_failure(self, pools, observer, make_name):
        table = make_name()
        await _create(observer, table)
        await set_schema(table, _BOOTSTRAP_COLUMNS)

        result = await execution_module.execution_node(
            {
                "payload": {"name": "a"},
                "target_table": table,
                # The second statement fails: the column already exists.
                "ddl_proposal": [_add_column(table, "name"), _add_column(table, "name")],
            }
        )

        assert result["execution_error"] is not None
        assert await _live_columns(observer, table) == ["id", "ingested_at", "name"]
        assert await get_schema(table) is None

    async def test_redis_down(self, pools, observer, make_name, monkeypatch):
        table = make_name()
        await _create(observer, table)
        _kill_redis(monkeypatch)

        result = await execution_module.execution_node(
            {
                "payload": {"name": "a"},
                "target_table": table,
                "ddl_proposal": [_add_column(table, "name")],
            }
        )

        assert result["terminal_status"] == "SUCCESS"

    async def test_semantic_reader_sees_the_new_schema(
        self, pools, observer, make_name
    ):
        table = make_name()
        await _create(observer, table)
        await get_graph_hints("orders", _fk_items(table), observer)  # fills the cache

        await execution_module.execution_node(
            {
                "payload": {"name": "a"},
                "target_table": table,
                "ddl_proposal": [_add_column(table, "name")],
            }
        )
        await get_graph_hints("orders", _fk_items(table), observer)

        assert await get_schema(table) == {**_BOOTSTRAP_COLUMNS, "name": "text"}


# ═══════════════════════════════════════════════════════════════════════════════
# Everything else reads information_schema live
# ═══════════════════════════════════════════════════════════════════════════════

class TestLiveReaders:

    async def test_insert_builder_never_reads_the_cache(
        self, observer, make_name, monkeypatch
    ):
        table = make_name()
        await _create(observer, table, ", name TEXT")
        await set_schema(table, _POISON)

        async def _forbidden(*args, **kwargs):
            raise AssertionError("insert_builder read the schema cache")

        monkeypatch.setattr(schema_cache, "get_schema", _forbidden)

        stmt = await build_insert(table, {"name": "a", "no_such_column": "b"}, observer)

        assert stmt.sql == f"INSERT INTO {table} (name) VALUES (%s) RETURNING id"
        assert stmt.bound_values == ["a"]

    def test_only_the_semantic_layer_imports_the_reader(self):
        app_dir = Path(__file__).resolve().parents[1] / "app"
        readers = set()
        for path in app_dir.rglob("*.py"):
            for node in ast.walk(ast.parse(path.read_text(encoding="utf-8"))):
                if not isinstance(node, ast.ImportFrom | ast.Import):
                    continue
                names = {alias.name for alias in node.names}
                module = getattr(node, "module", None) or ""
                # The function itself, or the whole module (which exposes it).
                if (
                    (module == "app.cache.schema_cache" and "get_schema" in names)
                    or (module == "app.cache" and "schema_cache" in names)
                    or "app.cache.schema_cache" in names
                ):
                    readers.add(path.relative_to(app_dir).as_posix())

        assert readers == {"semantic/semantic_graph.py"}

    async def test_healing_path_cannot_commit_ddl(self, observer, make_name):
        """healing runs LLM SQL that may pass the allowlist as ALTER TABLE.

        ``execute_insert`` needs a returned row, so the savepoint rolls the DDL
        back: healing is not a DDL path and needs no invalidation.
        """
        table = make_name()
        await _create(observer, table)
        stmt = InsertStatement(sql=f"ALTER TABLE {table} ADD COLUMN x TEXT", bound_values=[])

        with pytest.raises(InsertExecutionError):
            await execute_insert(stmt, observer)

        assert await _live_columns(observer, table) == ["id", "ingested_at"]

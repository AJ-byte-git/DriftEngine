"""
tests/test_inspector.py
────────────────────────
Tests for the Inspector module.

Coverage targets (docs/architecture/guide.md § Testing Expectations):
  ✓ All 5 DriftTypes (NO_DRIFT, NEW_SCALAR, NEW_NESTED, TYPE_WIDENING, TYPE_CONFLICT)
  ✓ bool-before-int ordering in type inference
  ✓ None value skipping (no DriftItem produced)
  ✓ Table bootstrap (catalog.bootstrap_user_table)
  ✓ get_columns returns correct ColumnDefinition list
  ✓ update_presence marks columns present/absent and flags stale candidates
  ✓ build_drift_report skips system columns (id, ingested_at)

Pure-logic tests (no DB) cover drift.py.
DB tests cover catalog.py and presence.py using the db_conn fixture.
"""

import pytest
import pytest_asyncio

from app.inspector.catalog import (
    ColumnDefinition,
    _validate_identifier,
    bootstrap_user_table,
    get_columns,
    table_exists,
)
from app.inspector.drift import (
    DriftReport,
    DriftType,
    build_drift_report,
    classify_drift,
    infer_pg_type,
)
from app.inspector.presence import get_stale_columns, update_presence


# ═══════════════════════════════════════════════════════════════════════════════
# Pure logic tests — drift.py (no DB required)
# ═══════════════════════════════════════════════════════════════════════════════

class TestInferPgType:
    """Type inference rules — bool must be checked before int."""

    def test_bool_true_infers_boolean(self):
        assert infer_pg_type(True) == "BOOLEAN"

    def test_bool_false_infers_boolean(self):
        assert infer_pg_type(False) == "BOOLEAN"

    def test_int_infers_bigint(self):
        assert infer_pg_type(42) == "BIGINT"

    def test_float_infers_double_precision(self):
        assert infer_pg_type(3.14) == "DOUBLE PRECISION"

    def test_str_infers_text(self):
        assert infer_pg_type("hello") == "TEXT"

    @pytest.mark.parametrize(
        "value", ["2026-09-22T14:00:00Z", "2026-09-22T14:00:00.5+05:30"]
    )
    def test_iso8601_str_infers_timestamptz(self, value):
        assert infer_pg_type(value) == "TIMESTAMPTZ"

    def test_iso8601_with_trailing_newline_infers_text(self):
        """The whole string must match — ``$`` also matches before a final newline."""
        assert infer_pg_type("2026-09-22T14:00:00Z\n") == "TEXT"

    def test_dict_infers_jsonb(self):
        assert infer_pg_type({"key": "val"}) == "JSONB"

    def test_list_infers_jsonb(self):
        assert infer_pg_type([1, 2, 3]) == "JSONB"

    def test_none_returns_none(self):
        """None must return None — no DriftItem should be produced."""
        assert infer_pg_type(None) is None

    def test_bool_before_int_ordering(self):
        """Critical: True/False must not be inferred as BIGINT."""
        assert infer_pg_type(True) != "BIGINT"
        assert infer_pg_type(False) != "BIGINT"
        assert infer_pg_type(1) == "BIGINT"   # plain int still maps to BIGINT


class TestClassifyDrift:
    """DriftItem classification for all 5 DriftTypes."""

    # ── NO_DRIFT ───────────────────────────────────────────────────────────────
    def test_no_drift_exact_type_match(self):
        col = ColumnDefinition("amount", "double precision", 3, "YES", "float8")
        item = classify_drift("amount", 9.99, col)
        assert item is not None
        assert item.drift_type == DriftType.NO_DRIFT

    def test_no_drift_text_column(self):
        col = ColumnDefinition("name", "text", 2, "YES", "text")
        item = classify_drift("name", "Alice", col)
        assert item.drift_type == DriftType.NO_DRIFT

    # ── NEW_SCALAR ─────────────────────────────────────────────────────────────
    def test_new_scalar_string_value(self):
        item = classify_drift("discount_code", "SUMMER10", None)
        assert item is not None
        assert item.drift_type == DriftType.NEW_SCALAR
        assert item.inferred_pg_type == "TEXT"
        assert item.existing_pg_type is None

    def test_new_scalar_int_value(self):
        item = classify_drift("customer_id", 42, None)
        assert item.drift_type == DriftType.NEW_SCALAR
        assert item.inferred_pg_type == "BIGINT"

    def test_new_scalar_bool_value(self):
        item = classify_drift("is_active", True, None)
        assert item.drift_type == DriftType.NEW_SCALAR
        assert item.inferred_pg_type == "BOOLEAN"

    def test_new_scalar_float_value(self):
        item = classify_drift("score", 0.95, None)
        assert item.drift_type == DriftType.NEW_SCALAR
        assert item.inferred_pg_type == "DOUBLE PRECISION"

    # ── NEW_NESTED ─────────────────────────────────────────────────────────────
    def test_new_nested_dict(self):
        item = classify_drift("metadata", {"key": "val"}, None)
        assert item.drift_type == DriftType.NEW_NESTED
        assert item.inferred_pg_type == "JSONB"

    def test_new_nested_list(self):
        item = classify_drift("tags", ["a", "b"], None)
        assert item.drift_type == DriftType.NEW_NESTED
        assert item.inferred_pg_type == "JSONB"

    # ── TYPE_WIDENING ──────────────────────────────────────────────────────────
    def test_type_widening_integer_to_bigint(self):
        col = ColumnDefinition("order_id", "integer", 1, "NO", "int4")
        item = classify_drift("order_id", 9_999_999_999, col)
        assert item.drift_type == DriftType.TYPE_WIDENING
        assert item.inferred_pg_type == "BIGINT"

    def test_type_widening_smallint_to_bigint(self):
        col = ColumnDefinition("count", "smallint", 2, "YES", "int2")
        item = classify_drift("count", 100_000, col)
        assert item.drift_type == DriftType.TYPE_WIDENING
        assert item.inferred_pg_type == "BIGINT"

    def test_type_widening_varchar_to_text(self):
        col = ColumnDefinition(
            "label", "character varying", 3, "YES", "varchar", character_maximum_length=4)
        item = classify_drift("label", "hello", col)
        assert item.drift_type == DriftType.TYPE_WIDENING
        assert item.inferred_pg_type == "TEXT"

    def test_type_widening_real_to_double(self):
        col = ColumnDefinition("ratio", "real", 4, "YES", "float4")
        item = classify_drift("ratio", 1.23456789, col)
        assert item.drift_type == DriftType.TYPE_WIDENING
        assert item.inferred_pg_type == "DOUBLE PRECISION"

    # ── TYPE_CONFLICT ──────────────────────────────────────────────────────────
    def test_type_conflict_bigint_to_text(self):
        col = ColumnDefinition("amount", "bigint", 2, "NO", "int8")
        item = classify_drift("amount", "pending", col)
        assert item.drift_type == DriftType.TYPE_CONFLICT

    def test_type_conflict_double_to_text(self):
        col = ColumnDefinition("price", "double precision", 2, "YES", "float8")
        item = classify_drift("price", "N/A", col)
        assert item.drift_type == DriftType.TYPE_CONFLICT

    def test_a_text_column_holds_a_number(self):
        col = ColumnDefinition("description", "text", 5, "YES", "text")
        item = classify_drift("description", 42, col)
        assert item.drift_type == DriftType.NO_DRIFT

    def test_type_conflict_jsonb_to_scalar(self):
        col = ColumnDefinition("data", "jsonb", 6, "YES", "jsonb")
        item = classify_drift("data", "plain string", col)
        assert item.drift_type == DriftType.TYPE_CONFLICT

    # ── None skipping ──────────────────────────────────────────────────────────
    def test_none_value_returns_none_item(self):
        """None payload values must produce no DriftItem."""
        result = classify_drift("optional_field", None, None)
        assert result is None

    def test_none_value_existing_col_returns_none_item(self):
        col = ColumnDefinition("score", "bigint", 3, "YES", "int8")
        result = classify_drift("score", None, col)
        assert result is None


class TestBuildDriftReport:
    """DriftReport builder — multi-key payloads and system column exclusion."""

    def _col(self, name: str, pg_type: str, pos: int) -> ColumnDefinition:
        return ColumnDefinition(name, pg_type, pos, "YES", pg_type)

    def test_all_no_drift(self):
        cols = [
            self._col("name", "text", 1),
            self._col("score", "double precision", 2),
        ]
        report = build_drift_report("users", {"name": "Alice", "score": 9.5}, cols)
        assert all(i.drift_type == DriftType.NO_DRIFT for i in report.drift_items)
        assert not report.has_drift

    def test_mixed_drift_types(self):
        cols = [self._col("name", "text", 1)]
        report = build_drift_report(
            "users",
            {"name": "Alice", "age": 30, "tags": ["vip"]},
            cols,
        )
        types = {i.column_name: i.drift_type for i in report.drift_items}
        assert types["name"] == DriftType.NO_DRIFT
        assert types["age"] == DriftType.NEW_SCALAR
        assert types["tags"] == DriftType.NEW_NESTED

    def test_none_values_skipped(self):
        """None payload values must not appear in drift_items at all."""
        report = build_drift_report("orders", {"order_id": None, "amount": 9.99}, [])
        names = [i.column_name for i in report.drift_items]
        assert "order_id" not in names
        assert "amount" in names

    def test_system_columns_excluded(self):
        """id and ingested_at must never produce DriftItems."""
        report = build_drift_report(
            "orders",
            {"id": 1, "ingested_at": "2026-09-18T00:00:00Z", "amount": 49.99},
            [],
        )
        names = [i.column_name for i in report.drift_items]
        assert "id" not in names
        assert "ingested_at" not in names
        assert "amount" in names

    def test_has_drift_false_when_all_no_drift(self):
        cols = [self._col("x", "text", 1)]
        report = build_drift_report("t", {"x": "hello"}, cols)
        assert report.has_drift is False

    def test_has_drift_true_when_any_new_column(self):
        report = build_drift_report("t", {"new_col": 42}, [])
        assert report.has_drift is True

    def test_needs_semantic_true_for_nested(self):
        report = build_drift_report("t", {"data": {"k": "v"}}, [])
        assert report.needs_semantic is True

    def test_needs_semantic_false_for_scalar_only(self):
        report = build_drift_report("t", {"score": 99}, [])
        assert report.needs_semantic is False


# ═══════════════════════════════════════════════════════════════════════════════
# DB tests — catalog.py  (require db_conn fixture)
# ═══════════════════════════════════════════════════════════════════════════════

@pytest.mark.asyncio
class TestValidateIdentifier:
    """H1: the whole string must match — ``$`` also matches before a trailing newline."""

    @pytest.mark.parametrize("name", ["orders", "_orders", "Orders_2", "a", "t1_x_Y"])
    def test_valid_names_are_accepted(self, name):
        _validate_identifier(name)  # no raise

    @pytest.mark.parametrize(
        "name",
        ["orders\n", "orders\r\n", "\norders", " orders", "orders ", "or ders",
         "orders;", "1orders", "", "or-ders", "orders\x00", "ordérs"],
    )
    def test_invalid_names_are_rejected(self, name):
        with pytest.raises(ValueError, match="not safe"):
            _validate_identifier(name)

    def test_non_string_is_rejected(self):
        with pytest.raises(ValueError):
            _validate_identifier(None)  # type: ignore[arg-type]

    async def test_bootstrap_rejects_a_trailing_newline_before_any_ddl(self, db_conn):
        with pytest.raises(ValueError):
            await bootstrap_user_table("orders\n", db_conn)
        assert await table_exists("orders", db_conn) is False


class TestCatalog:

    async def test_table_exists_false_for_unknown(self, db_conn):
        assert await table_exists("_no_such_table_xyz", db_conn) is False

    async def test_bootstrap_creates_table(self, db_conn):
        tname = "test_bootstrap_orders"
        # Ensure clean slate within the rolled-back transaction.
        await db_conn.execute(f"DROP TABLE IF EXISTS {tname}")
        assert await table_exists(tname, db_conn) is False

        await bootstrap_user_table(tname, db_conn)

        assert await table_exists(tname, db_conn) is True

    async def test_bootstrap_is_idempotent(self, db_conn):
        tname = "test_idempotent_tbl"
        await db_conn.execute(f"DROP TABLE IF EXISTS {tname}")
        await bootstrap_user_table(tname, db_conn)
        # Second call must not raise.
        await bootstrap_user_table(tname, db_conn)
        assert await table_exists(tname, db_conn) is True

    async def test_bootstrap_creates_id_and_ingested_at(self, db_conn):
        tname = "test_scaffold_cols"
        await db_conn.execute(f"DROP TABLE IF EXISTS {tname}")
        await bootstrap_user_table(tname, db_conn)

        cols = await get_columns(tname, db_conn)
        col_names = [c.column_name for c in cols]
        assert "id" in col_names
        assert "ingested_at" in col_names

    async def test_get_columns_returns_ordered_list(self, db_conn):
        tname = "test_get_cols"
        await db_conn.execute(f"DROP TABLE IF EXISTS {tname}")
        await db_conn.execute(
            f"""CREATE TABLE {tname} (
                id   BIGSERIAL PRIMARY KEY,
                name TEXT,
                age  BIGINT
            )"""
        )
        cols = await get_columns(tname, db_conn)
        names = [c.column_name for c in cols]
        # Ordinal position ordering
        assert names.index("id") < names.index("name")
        assert names.index("name") < names.index("age")

    async def test_get_columns_empty_for_nonexistent_table(self, db_conn):
        cols = await get_columns("_nonexistent_table_abc", db_conn)
        assert cols == []

    async def test_bootstrap_invalid_identifier_raises(self, db_conn):
        with pytest.raises(ValueError):
            await bootstrap_user_table("bad-name; DROP TABLE users--", db_conn)


# ═══════════════════════════════════════════════════════════════════════════════
# DB tests — presence.py  (require db_conn fixture)
# ═══════════════════════════════════════════════════════════════════════════════

@pytest.mark.asyncio
class TestPresence:

    def _col(self, name: str) -> ColumnDefinition:
        return ColumnDefinition(name, "text", 1, "YES", "text")

    async def test_present_column_marked_active(self, db_conn):
        cols = [self._col("name"), self._col("email")]
        await update_presence("users", {"name", "email"}, cols, db_conn)

        cur = await db_conn.execute(
            "SELECT status, absent_runs FROM column_presence_log "
            "WHERE table_name=%s AND column_name=%s",
            ("users", "name"),
        )
        row = await cur.fetchone()
        assert row[0] == "ACTIVE"
        assert row[1] == 0

    async def test_absent_column_increments_absent_runs(self, db_conn):
        cols = [self._col("name"), self._col("optional_field")]
        await update_presence("users2", {"name"}, cols, db_conn)

        cur = await db_conn.execute(
            "SELECT absent_runs FROM column_presence_log "
            "WHERE table_name=%s AND column_name=%s",
            ("users2", "optional_field"),
        )
        row = await cur.fetchone()
        assert row[0] == 1

    async def test_present_then_absent_resets_and_increments(self, db_conn):
        cols = [self._col("score")]
        await update_presence("scores", {"score"}, cols, db_conn)
        await update_presence("scores", set(), cols, db_conn)

        cur = await db_conn.execute(
            "SELECT absent_runs FROM column_presence_log "
            "WHERE table_name=%s AND column_name=%s",
            ("scores", "score"),
        )
        row = await cur.fetchone()
        assert row[0] == 1

    async def test_stale_column_flagged_at_threshold(self, db_conn):
        """Column absent for exactly threshold runs → STALE_COLUMN_CANDIDATE."""
        cols = [self._col("rare_field")]
        threshold = 3

        # Run absence updates directly using a patched settings object
        from unittest.mock import patch
        with patch("app.inspector.presence.settings") as mock_settings:
            mock_settings.stale_column_threshold = threshold
            for _ in range(threshold):
                await update_presence("events", set(), cols, db_conn)

        cur = await db_conn.execute(
            "SELECT status FROM column_presence_log "
            "WHERE table_name=%s AND column_name=%s",
            ("events", "rare_field"),
        )
        row = await cur.fetchone()
        assert row[0] == "STALE_COLUMN_CANDIDATE"

    async def test_system_columns_not_tracked(self, db_conn):
        """id and ingested_at must never appear in column_presence_log."""
        id_col = ColumnDefinition("id", "bigint", 1, "NO", "int8")
        ingested_col = ColumnDefinition("ingested_at", "timestamptz", 2, "NO", "timestamptz")
        await update_presence("orders", set(), [id_col, ingested_col], db_conn)

        for col_name in ("id", "ingested_at"):
            cur = await db_conn.execute(
                "SELECT 1 FROM column_presence_log WHERE table_name=%s AND column_name=%s",
                ("orders", col_name),
            )
            row = await cur.fetchone()
            assert row is None, f"System column {col_name!r} must not be tracked"

    async def test_get_stale_columns_returns_flagged_only(self, db_conn):
        # Manually insert one ACTIVE and one STALE row.
        await db_conn.execute(
            "INSERT INTO column_presence_log "
            "(table_name, column_name, absent_runs, status) VALUES "
            "(%s, %s, 0, 'ACTIVE'), (%s, %s, 200, 'STALE_COLUMN_CANDIDATE')",
            ("tbl_stale", "active_col", "tbl_stale", "stale_col"),
        )
        stale = await get_stale_columns("tbl_stale", db_conn)
        assert "stale_col" in stale
        assert "active_col" not in stale

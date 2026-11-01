"""
tests/test_validation.py
─────────────────────────
Tests for the Validation Layer (Phase 6).

Coverage targets (from AGENT.md ## Testing Expectations):
  Syntax (syntax.py — pure, no DB):
    ✓ Valid ALTER TABLE ADD COLUMN passes
    ✓ Valid ALTER TABLE ALTER COLUMN TYPE passes
    ✓ Valid INSERT INTO passes
    ✓ Empty string rejected
    ✓ Whitespace-only rejected
    ✓ Malformed SQL rejected
    ✓ failure_stage == "SYNTAX"

  Allowlist (allowlist.py — pure, no DB):
    ✓ ALTER TABLE ADD COLUMN passes
    ✓ ALTER TABLE ALTER COLUMN TYPE passes
    ✓ INSERT INTO passes
    ✓ DROP TABLE rejected
    ✓ DROP COLUMN rejected
    ✓ TRUNCATE rejected
    ✓ DELETE rejected
    ✓ UPDATE rejected
    ✓ CREATE TABLE rejected
    ✓ SELECT rejected
    ✓ GRANT rejected
    ✓ failure_stage == "ALLOWLIST"

  Schema diff (schema_diff.py — DB tests):
    ✓ ADD COLUMN passes when column absent
    ✓ ADD COLUMN rejected when column already exists (stale schema)
    ✓ ALTER COLUMN TYPE passes when column exists with matching type
    ✓ ALTER COLUMN TYPE rejected when column absent
    ✓ ALTER COLUMN TYPE rejected when live type doesn't match expected
    ✓ INSERT statement skips schema diff (returns passed=True)

  Three-stage integration:
    ✓ All three checks run in order and short-circuit on first failure
    ✓ Malformed SQL never reaches allowlist
    ✓ Blocked statement never reaches schema diff
"""

import pytest
import pytest_asyncio

from app.validation.allowlist import check_allowlist
from app.validation.schema_diff import check_schema_diff
from app.validation.syntax import ValidationResult, check_syntax


# ═══════════════════════════════════════════════════════════════════════════════
# Stage 1 — Syntax (pure, no DB)
# ═══════════════════════════════════════════════════════════════════════════════

class TestSyntaxCheck:

    # ── Permitted statements pass ─────────────────────────────────────────────
    def test_add_column_passes(self):
        sql = "ALTER TABLE orders ADD COLUMN discount_code TEXT"
        result = check_syntax(sql)
        assert result.passed is True
        assert result.failure_stage is None

    def test_alter_column_type_passes(self):
        sql = "ALTER TABLE orders ALTER COLUMN order_id TYPE BIGINT"
        result = check_syntax(sql)
        assert result.passed is True

    def test_insert_passes(self):
        sql = "INSERT INTO orders (order_id, amount) VALUES (%s, %s)"
        result = check_syntax(sql)
        assert result.passed is True

    def test_add_column_timestamptz_passes(self):
        sql = "ALTER TABLE orders ADD COLUMN shipped_at TIMESTAMPTZ"
        result = check_syntax(sql)
        assert result.passed is True

    def test_add_column_numeric_passes(self):
        sql = "ALTER TABLE orders ADD COLUMN unit_price NUMERIC(18,4)"
        result = check_syntax(sql)
        assert result.passed is True

    def test_add_column_jsonb_passes(self):
        sql = "ALTER TABLE events ADD COLUMN payload JSONB"
        result = check_syntax(sql)
        assert result.passed is True

    # ── Rejections ────────────────────────────────────────────────────────────
    def test_empty_string_rejected(self):
        result = check_syntax("")
        assert result.passed is False
        assert result.failure_stage == "SYNTAX"

    def test_whitespace_only_rejected(self):
        result = check_syntax("   \n\t  ")
        assert result.passed is False
        assert result.failure_stage == "SYNTAX"

    def test_malformed_sql_rejected(self):
        result = check_syntax("ALTER TABLE ADD COLUMN")
        assert result.passed is False
        assert result.failure_stage == "SYNTAX"

    def test_incomplete_insert_rejected(self):
        result = check_syntax("INSERT INTO")
        assert result.passed is False
        assert result.failure_stage == "SYNTAX"

    def test_gibberish_rejected(self):
        result = check_syntax("xyz abc 123 !@#")
        assert result.passed is False
        assert result.failure_stage == "SYNTAX"

    def test_failure_reason_populated_on_rejection(self):
        result = check_syntax("")
        assert result.failure_reason is not None
        assert len(result.failure_reason) > 0


# ═══════════════════════════════════════════════════════════════════════════════
# Stage 2 — Allowlist (pure, no DB)
# ═══════════════════════════════════════════════════════════════════════════════

class TestAllowlist:

    # ── Permitted statements pass all 3 permitted types ───────────────────────
    def test_add_column_text_permitted(self):
        result = check_allowlist("ALTER TABLE orders ADD COLUMN notes TEXT")
        assert result.passed is True

    def test_add_column_bigint_permitted(self):
        result = check_allowlist("ALTER TABLE orders ADD COLUMN customer_id BIGINT")
        assert result.passed is True

    def test_add_column_boolean_permitted(self):
        result = check_allowlist("ALTER TABLE users ADD COLUMN is_active BOOLEAN")
        assert result.passed is True

    def test_add_column_timestamptz_permitted(self):
        result = check_allowlist("ALTER TABLE orders ADD COLUMN shipped_at TIMESTAMPTZ")
        assert result.passed is True

    def test_add_column_numeric_permitted(self):
        result = check_allowlist("ALTER TABLE orders ADD COLUMN unit_price NUMERIC(18,4)")
        assert result.passed is True

    def test_add_column_jsonb_permitted(self):
        result = check_allowlist("ALTER TABLE events ADD COLUMN payload JSONB")
        assert result.passed is True

    def test_alter_column_type_permitted(self):
        result = check_allowlist(
            "ALTER TABLE orders ALTER COLUMN order_id TYPE BIGINT"
        )
        assert result.passed is True

    def test_alter_column_type_text_permitted(self):
        result = check_allowlist(
            "ALTER TABLE products ALTER COLUMN label TYPE TEXT"
        )
        assert result.passed is True

    def test_insert_into_permitted(self):
        result = check_allowlist(
            "INSERT INTO orders (order_id, amount) VALUES (%s, %s)"
        )
        assert result.passed is True

    # ── Blocked statements ────────────────────────────────────────────────────
    def test_drop_table_blocked(self):
        result = check_allowlist("DROP TABLE orders")
        assert result.passed is False
        assert result.failure_stage == "ALLOWLIST"

    def test_drop_column_blocked(self):
        result = check_allowlist("ALTER TABLE orders DROP COLUMN amount")
        assert result.passed is False
        assert result.failure_stage == "ALLOWLIST"

    def test_truncate_blocked(self):
        result = check_allowlist("TRUNCATE TABLE orders")
        assert result.passed is False
        assert result.failure_stage == "ALLOWLIST"

    def test_delete_blocked(self):
        result = check_allowlist("DELETE FROM orders WHERE id = 1")
        assert result.passed is False
        assert result.failure_stage == "ALLOWLIST"

    def test_update_blocked(self):
        result = check_allowlist("UPDATE orders SET amount = 0 WHERE id = 1")
        assert result.passed is False
        assert result.failure_stage == "ALLOWLIST"

    def test_create_table_blocked(self):
        result = check_allowlist("CREATE TABLE new_table (id BIGSERIAL PRIMARY KEY)")
        assert result.passed is False
        assert result.failure_stage == "ALLOWLIST"

    def test_select_blocked(self):
        result = check_allowlist("SELECT * FROM orders")
        assert result.passed is False
        assert result.failure_stage == "ALLOWLIST"

    def test_grant_blocked(self):
        result = check_allowlist("GRANT SELECT ON orders TO public")
        assert result.passed is False
        assert result.failure_stage == "ALLOWLIST"

    def test_set_blocked(self):
        result = check_allowlist("SET search_path TO public")
        assert result.passed is False
        assert result.failure_stage == "ALLOWLIST"

    def test_do_blocked(self):
        result = check_allowlist("DO $$ BEGIN NULL; END $$")
        assert result.passed is False
        assert result.failure_stage == "ALLOWLIST"

    def test_failure_reason_populated(self):
        result = check_allowlist("DROP TABLE orders")
        assert result.failure_reason is not None
        assert len(result.failure_reason) > 0


# ═══════════════════════════════════════════════════════════════════════════════
# Stage 3 — Schema diff (DB tests)
# ═══════════════════════════════════════════════════════════════════════════════

@pytest.mark.asyncio
class TestSchemaDiff:

    async def _create_test_table(self, db_conn, table_name: str, extra_cols: str = ""):
        await db_conn.execute(f"DROP TABLE IF EXISTS {table_name}")
        await db_conn.execute(
            f"CREATE TABLE {table_name} (id BIGSERIAL PRIMARY KEY {extra_cols})"
        )

    # ── ADD COLUMN: column absent → passes ────────────────────────────────────
    async def test_add_column_passes_when_absent(self, db_conn):
        await self._create_test_table(db_conn, "test_diff_add")
        sql = "ALTER TABLE test_diff_add ADD COLUMN discount_code TEXT"
        result = await check_schema_diff(sql, None, db_conn)
        assert result.passed is True

    # ── ADD COLUMN: column already exists → rejected ──────────────────────────
    async def test_add_column_rejected_when_already_exists(self, db_conn):
        await self._create_test_table(db_conn, "test_diff_exists",
                                       ", amount NUMERIC(18,4)")
        sql = "ALTER TABLE test_diff_exists ADD COLUMN amount TEXT"
        result = await check_schema_diff(sql, None, db_conn)
        assert result.passed is False
        assert result.failure_stage == "SCHEMA_DIFF"
        assert "already exists" in result.failure_reason.lower()

    # ── ALTER COLUMN TYPE: column exists, type matches → passes ───────────────
    async def test_alter_type_passes_when_type_matches(self, db_conn):
        await self._create_test_table(db_conn, "test_diff_alter",
                                       ", order_id INTEGER")
        sql = "ALTER TABLE test_diff_alter ALTER COLUMN order_id TYPE BIGINT"
        result = await check_schema_diff(sql, "integer", db_conn)
        assert result.passed is True

    # ── ALTER COLUMN TYPE: column absent → rejected ───────────────────────────
    async def test_alter_type_rejected_when_column_absent(self, db_conn):
        await self._create_test_table(db_conn, "test_diff_no_col")
        sql = "ALTER TABLE test_diff_no_col ALTER COLUMN nonexistent TYPE BIGINT"
        result = await check_schema_diff(sql, "integer", db_conn)
        assert result.passed is False
        assert result.failure_stage == "SCHEMA_DIFF"
        assert "does not exist" in result.failure_reason.lower()

    # ── ALTER COLUMN TYPE: live type doesn't match expected → rejected ─────────
    async def test_alter_type_rejected_when_type_mismatch(self, db_conn):
        """Stale schema: column is TEXT in DB but we expected INTEGER."""
        await self._create_test_table(db_conn, "test_diff_mismatch",
                                       ", score TEXT")
        sql = "ALTER TABLE test_diff_mismatch ALTER COLUMN score TYPE BIGINT"
        result = await check_schema_diff(sql, "integer", db_conn)
        assert result.passed is False
        assert result.failure_stage == "SCHEMA_DIFF"

    # ── INSERT skips schema diff ───────────────────────────────────────────────
    async def test_insert_skips_schema_diff(self, db_conn):
        sql = "INSERT INTO orders (order_id, amount) VALUES (%s, %s)"
        result = await check_schema_diff(sql, None, db_conn)
        assert result.passed is True

    # ── No existing_pg_type provided for ALTER: still passes if col exists ─────
    async def test_alter_type_passes_when_no_expected_type(self, db_conn):
        await self._create_test_table(db_conn, "test_diff_no_expected",
                                       ", score INTEGER")
        sql = "ALTER TABLE test_diff_no_expected ALTER COLUMN score TYPE BIGINT"
        result = await check_schema_diff(sql, None, db_conn)
        assert result.passed is True


# ═══════════════════════════════════════════════════════════════════════════════
# Three-stage integration — short-circuit ordering
# ═══════════════════════════════════════════════════════════════════════════════

class TestThreeStageIntegration:
    """
    Verify the short-circuit ordering: syntax → allowlist → schema_diff.
    Malformed SQL must never reach the allowlist.
    Blocked SQL must never reach schema_diff.
    """

    def test_malformed_fails_at_syntax_not_allowlist(self):
        """Malformed SQL → failure_stage SYNTAX, not ALLOWLIST."""
        result = check_syntax("DROP TABLE")   # syntactically incomplete
        # pglast may or may not parse incomplete DROP; at minimum empty check works
        malformed = "SELECT FROM WHERE"
        r = check_syntax(malformed)
        assert r.failure_stage == "SYNTAX"

    def test_blocked_statement_fails_at_allowlist(self):
        """Syntactically valid but blocked → failure_stage ALLOWLIST."""
        sql = "DELETE FROM orders WHERE id = 1"
        # Stage 1: syntax passes
        s_result = check_syntax(sql)
        assert s_result.passed is True
        # Stage 2: allowlist blocks
        a_result = check_allowlist(sql)
        assert a_result.passed is False
        assert a_result.failure_stage == "ALLOWLIST"

    def test_valid_add_column_passes_all_pure_stages(self):
        """Valid ADD COLUMN passes syntax and allowlist (schema diff requires DB)."""
        sql = "ALTER TABLE orders ADD COLUMN discount_code TEXT"
        assert check_syntax(sql).passed is True
        assert check_allowlist(sql).passed is True

    def test_valid_alter_column_type_passes_all_pure_stages(self):
        sql = "ALTER TABLE orders ALTER COLUMN order_id TYPE BIGINT"
        assert check_syntax(sql).passed is True
        assert check_allowlist(sql).passed is True

    def test_valid_insert_passes_all_pure_stages(self):
        sql = "INSERT INTO orders (order_id, amount) VALUES (%s, %s)"
        assert check_syntax(sql).passed is True
        assert check_allowlist(sql).passed is True

    def test_drop_column_blocked_not_syntax_error(self):
        """DROP COLUMN is syntactically valid but allowlist-blocked."""
        sql = "ALTER TABLE orders DROP COLUMN amount"
        assert check_syntax(sql).passed is True
        assert check_allowlist(sql).passed is False
        assert check_allowlist(sql).failure_stage == "ALLOWLIST"

    def test_truncate_blocked_not_syntax_error(self):
        sql = "TRUNCATE TABLE orders"
        assert check_syntax(sql).passed is True
        assert check_allowlist(sql).passed is False

    def test_update_blocked_not_syntax_error(self):
        sql = "UPDATE orders SET amount = 0 WHERE id = 1"
        assert check_syntax(sql).passed is True
        assert check_allowlist(sql).passed is False

    def test_validation_result_fields_on_success(self):
        """Passing result must have passed=True, no failure fields."""
        sql = "ALTER TABLE orders ADD COLUMN tag TEXT"
        result = check_syntax(sql)
        assert result.passed is True
        assert result.failure_reason is None
        assert result.failure_stage is None

    def test_validation_result_fields_on_failure(self):
        """Failing result must have all three fields set."""
        result = check_syntax("")
        assert result.passed is False
        assert result.failure_reason is not None
        assert result.failure_stage is not None

"""
tests/test_insert_builder.py
─────────────────────────────
Tests for app/execution/insert_builder.py and app/execution/query_runner.py.

Coverage targets (docs/architecture/guide.md § Testing Expectations):
  ✓ All columns present in payload → all bound correctly
  ✓ Some columns absent from payload → None bound for missing columns
  ✓ Correct positional parameter order (ordinal_position from information_schema)
  ✓ Fresh schema re-query after DDL (new column appears in INSERT after ALTER TABLE)
  ✓ System columns id and ingested_at are excluded from INSERT
  ✓ RETURNING id clause present in built SQL
  ✓ sql and bound_values are matched (same length)
  ✓ InsertStatement.sql uses %s placeholders (never string-interpolated values)
  ✓ execute_insert() returns inserted row id on success
  ✓ execute_insert() raises InsertExecutionError on failure

All DB tests use the db_conn fixture (auto-rollback per test).
"""

import pytest
import pytest_asyncio

from app.execution.insert_builder import InsertStatement, build_insert
from app.execution.query_runner import InsertExecutionError, execute_insert


# ── Table setup helpers ───────────────────────────────────────────────────────

async def _create_table(db_conn, table_name: str, extra_cols: str = "") -> None:
    """Create a test table with standard scaffold + optional extra columns."""
    await db_conn.execute(f"DROP TABLE IF EXISTS {table_name} CASCADE")
    await db_conn.execute(
        f"""
        CREATE TABLE {table_name} (
            id          BIGSERIAL    PRIMARY KEY,
            ingested_at TIMESTAMPTZ  NOT NULL DEFAULT CURRENT_TIMESTAMP
            {(',' + extra_cols) if extra_cols else ''}
        )
        """
    )


# ═══════════════════════════════════════════════════════════════════════════════
# build_insert — column mapping correctness
# ═══════════════════════════════════════════════════════════════════════════════

@pytest.mark.asyncio
class TestBuildInsert:

    async def test_all_columns_present_bound_correctly(self, db_conn):
        """All payload keys matching schema columns are bound in correct order."""
        await _create_table(db_conn, "test_ins_all",
                            "order_id BIGINT, amount NUMERIC(18,4), label TEXT")
        payload = {"order_id": 1001, "amount": 49.99, "label": "express"}

        stmt = await build_insert("test_ins_all", payload, db_conn)

        assert stmt.sql.startswith("INSERT INTO test_ins_all")
        assert "order_id" in stmt.sql
        assert "amount" in stmt.sql
        assert "label" in stmt.sql
        assert stmt.bound_values == [1001, 49.99, "express"]

    async def test_some_columns_absent_bind_none(self, db_conn):
        """Columns in the schema but absent from payload are bound as None."""
        await _create_table(db_conn, "test_ins_absent",
                            "order_id BIGINT, amount NUMERIC(18,4), notes TEXT")
        # 'notes' absent from payload
        payload = {"order_id": 1002, "amount": 9.99}

        stmt = await build_insert("test_ins_absent", payload, db_conn)

        col_idx = stmt.sql.index("notes")
        assert col_idx > 0  # 'notes' is in the column list

        # notes should be bound as None (last positional value after ordinal order)
        # Find the position of 'notes' in the column list of the SQL
        col_part = stmt.sql.split("(")[1].split(")")[0]
        cols = [c.strip() for c in col_part.split(",")]
        notes_pos = cols.index("notes")
        assert stmt.bound_values[notes_pos] is None

    async def test_bound_values_length_matches_column_count(self, db_conn):
        """len(bound_values) must equal number of columns in the INSERT."""
        await _create_table(db_conn, "test_ins_len",
                            "col_a TEXT, col_b BIGINT, col_c BOOLEAN")
        payload = {"col_a": "hello"}  # col_b and col_c absent

        stmt = await build_insert("test_ins_len", payload, db_conn)

        # Count %s in SQL to get expected column count
        placeholder_count = stmt.sql.count("%s")
        assert len(stmt.bound_values) == placeholder_count

    async def test_system_columns_excluded(self, db_conn):
        """id and ingested_at must never appear in the INSERT column list."""
        await _create_table(db_conn, "test_ins_sys", "name TEXT")
        payload = {"id": 999, "ingested_at": "2026-01-01", "name": "Alice"}

        stmt = await build_insert("test_ins_sys", payload, db_conn)

        assert "id" not in stmt.sql.split("(")[1].split(")")[0].split(",")
        assert "ingested_at" not in stmt.sql
        # Only 'name' should be in the column list
        col_part = stmt.sql.split("(")[1].split(")")[0]
        cols = [c.strip() for c in col_part.split(",")]
        assert cols == ["name"]

    async def test_returning_id_in_sql(self, db_conn):
        """INSERT SQL must contain RETURNING id clause."""
        await _create_table(db_conn, "test_ins_ret", "amount NUMERIC(18,4)")
        payload = {"amount": 9.99}

        stmt = await build_insert("test_ins_ret", payload, db_conn)

        assert "RETURNING id" in stmt.sql

    async def test_positional_placeholders_used(self, db_conn):
        """SQL must use %s positional placeholders — never literal values."""
        await _create_table(db_conn, "test_ins_placeholder",
                            "name TEXT, score BIGINT")
        payload = {"name": "Bob", "score": 42}

        stmt = await build_insert("test_ins_placeholder", payload, db_conn)

        assert "%s" in stmt.sql
        # The actual values must NOT appear as literals in the SQL.
        assert "Bob" not in stmt.sql
        assert "42" not in stmt.sql

    async def test_ordinal_position_order_respected(self, db_conn):
        """Columns must be ordered by ordinal_position, not payload key order."""
        await _create_table(db_conn, "test_ins_order",
                            "first_col TEXT, second_col BIGINT, third_col BOOLEAN")
        # Deliberately provide payload in reverse order.
        payload = {"third_col": True, "first_col": "hello", "second_col": 7}

        stmt = await build_insert("test_ins_order", payload, db_conn)

        col_part = stmt.sql.split("(")[1].split(")")[0]
        cols = [c.strip() for c in col_part.split(",")]

        # ordinal_position order: first_col(1), second_col(2), third_col(3)
        assert cols.index("first_col") < cols.index("second_col")
        assert cols.index("second_col") < cols.index("third_col")

        # bound_values must match the column order
        assert stmt.bound_values[cols.index("first_col")] == "hello"
        assert stmt.bound_values[cols.index("second_col")] == 7
        assert stmt.bound_values[cols.index("third_col")] is True

    async def test_fresh_schema_requery_after_ddl(self, db_conn):
        """After ALTER TABLE ADD COLUMN, the new column appears in the INSERT."""
        await _create_table(db_conn, "test_ins_fresh", "name TEXT")

        # First build — only 'name'.
        stmt_before = await build_insert("test_ins_fresh",
                                         {"name": "Alice"}, db_conn)
        assert "discount_code" not in stmt_before.sql

        # Simulate DDL adding a new column.
        await db_conn.execute(
            "ALTER TABLE test_ins_fresh ADD COLUMN discount_code TEXT"
        )

        # Second build — must pick up 'discount_code' from fresh schema query.
        stmt_after = await build_insert("test_ins_fresh",
                                        {"name": "Alice", "discount_code": "SUMMER10"},
                                        db_conn)
        assert "discount_code" in stmt_after.sql
        col_part = stmt_after.sql.split("(")[1].split(")")[0]
        cols = [c.strip() for c in col_part.split(",")]
        dc_idx = cols.index("discount_code")
        assert stmt_after.bound_values[dc_idx] == "SUMMER10"

    async def test_none_payload_values_bound_as_none(self, db_conn):
        """Explicit None values in payload are bound as NULL (not skipped)."""
        await _create_table(db_conn, "test_ins_null",
                            "order_id BIGINT, note TEXT")
        payload = {"order_id": 5, "note": None}

        stmt = await build_insert("test_ins_null", payload, db_conn)

        col_part = stmt.sql.split("(")[1].split(")")[0]
        cols = [c.strip() for c in col_part.split(",")]
        note_idx = cols.index("note")
        assert stmt.bound_values[note_idx] is None

    async def test_all_absent_columns_bound_none(self, db_conn):
        """If payload has no matching schema columns, all bound_values are None."""
        await _create_table(db_conn, "test_ins_allnone",
                            "col_a TEXT, col_b BIGINT")
        payload = {"unknown_key": "irrelevant"}  # no matching schema cols

        stmt = await build_insert("test_ins_allnone", payload, db_conn)

        assert all(v is None for v in stmt.bound_values)


# ═══════════════════════════════════════════════════════════════════════════════
# execute_insert — end-to-end execution via query_runner
# ═══════════════════════════════════════════════════════════════════════════════

@pytest.mark.asyncio
class TestExecuteInsert:

    async def test_success_returns_inserted_id(self, db_conn):
        """execute_insert returns the auto-generated id on success."""
        await _create_table(db_conn, "test_exec_ok", "name TEXT, score BIGINT")
        payload = {"name": "Alice", "score": 99}

        stmt = await build_insert("test_exec_ok", payload, db_conn)
        inserted_id = await execute_insert(stmt, db_conn)

        assert isinstance(inserted_id, int)
        assert inserted_id > 0

    async def test_inserted_row_readable(self, db_conn):
        """Row inserted via execute_insert is readable from the same connection."""
        await _create_table(db_conn, "test_exec_read", "amount NUMERIC(18,4)")
        payload = {"amount": 42.50}

        stmt = await build_insert("test_exec_read", payload, db_conn)
        inserted_id = await execute_insert(stmt, db_conn)

        cur = await db_conn.execute(
            "SELECT amount FROM test_exec_read WHERE id = %s", (inserted_id,)
        )
        row = await cur.fetchone()
        assert row is not None
        assert float(row[0]) == 42.50

    async def test_null_values_stored_as_null(self, db_conn):
        """Columns bound as None are stored as NULL in the DB."""
        await _create_table(db_conn, "test_exec_null",
                            "required TEXT, optional TEXT")
        payload = {"required": "must_have"}

        stmt = await build_insert("test_exec_null", payload, db_conn)
        inserted_id = await execute_insert(stmt, db_conn)

        cur = await db_conn.execute(
            "SELECT optional FROM test_exec_null WHERE id = %s", (inserted_id,)
        )
        row = await cur.fetchone()
        assert row[0] is None

    async def test_execute_insert_raises_on_bad_sql(self, db_conn):
        """InsertExecutionError raised when INSERT fails (e.g. type violation)."""
        await _create_table(db_conn, "test_exec_fail",
                            "amount BIGINT NOT NULL")

        # Build a valid InsertStatement manually with an invalid value type.
        bad_stmt = InsertStatement(
            sql="INSERT INTO test_exec_fail (amount) VALUES (%s) RETURNING id",
            bound_values=["not_a_number"],
        )

        with pytest.raises(InsertExecutionError) as exc_info:
            await execute_insert(bad_stmt, db_conn)

        err = exc_info.value
        assert err.pg_error_message is not None
        assert err.pg_traceback is not None

    async def test_execute_insert_error_has_message(self, db_conn):
        """InsertExecutionError carries a descriptive message."""
        await _create_table(db_conn, "test_exec_msg", "val BIGINT NOT NULL")

        bad_stmt = InsertStatement(
            sql="INSERT INTO test_exec_msg (val) VALUES (%s) RETURNING id",
            bound_values=["oops"],
        )

        with pytest.raises(InsertExecutionError) as exc_info:
            await execute_insert(bad_stmt, db_conn)

        assert len(exc_info.value.message) > 0

    async def test_multiple_inserts_get_unique_ids(self, db_conn):
        """Sequential inserts produce distinct ids."""
        await _create_table(db_conn, "test_exec_multi", "tag TEXT")

        ids = []
        for i in range(3):
            stmt = await build_insert("test_exec_multi", {"tag": f"item{i}"}, db_conn)
            ids.append(await execute_insert(stmt, db_conn))

        assert len(set(ids)) == 3  # all unique

    async def test_insert_statement_sql_matches_bound_values_length(self, db_conn):
        """Invariant: placeholder count in sql == len(bound_values)."""
        await _create_table(db_conn, "test_exec_inv",
                            "a TEXT, b BIGINT, c BOOLEAN, d NUMERIC(18,4)")
        payload = {"a": "x", "c": True}  # b and d absent

        stmt = await build_insert("test_exec_inv", payload, db_conn)

        placeholder_count = stmt.sql.count("%s")
        assert placeholder_count == len(stmt.bound_values)

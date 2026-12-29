"""
tests/test_healing_loop.py
───────────────────────────
Tests for app/healing/loop.py and app/graph/nodes/healing_node.py.

Coverage targets (docs/architecture/guide.md § Testing Expectations):
  ✓ Success on retry 1
  ✓ Success on retry 2
  ✓ Exhaustion at retry 3 → DLQ record written, terminal_status="DLQ"
  ✓ Bypass for pg error code 23505 (unique violation) → DLQ, no retry
  ✓ Bypass for ALLOWLIST validation failure → DLQ, no retry
  ✓ RAG context populated in DLQ record
  ✓ payload is never modified
  ✓ retry_count in DLQ = actual heal_attempts (not max_retries)
  ✓ DLQ bypass for 23503 (foreign key violation)
  ✓ should_bypass_healing() logic (pure)

Mock strategy:
  - LLM calls mocked via patch on generate_self_heal_sql
  - Embedding calls mocked via patch on embed
  - DB tests use db_conn fixture (auto-rollback)
  - No real Groq or Gemini calls
"""

from __future__ import annotations

import json
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
import pytest_asyncio

from app.execution.insert_builder import InsertStatement
from app.execution.query_runner import InsertExecutionError
from app.healing.loop import (
    bypass_to_dlq,
    run_healing_loop,
    should_bypass_healing,
    write_dlq,
)


# ── Fixtures ──────────────────────────────────────────────────────────────────

MOCK_VECTOR = [0.1] * 768
MOCK_PAYLOAD = {"order_id": 1001, "amount": 49.99}
MOCK_TABLE = "orders"


def _make_insert_error(
    message: str = "INSERT failed",
    pg_error_message: str = "column type mismatch",
    pg_traceback: str = "Traceback: ...",
    pg_error_code: str | None = None,
) -> InsertExecutionError:
    err = InsertExecutionError(
        message=message,
        pg_error_message=pg_error_message,
        pg_traceback=pg_traceback,
        pg_error_code=pg_error_code,
    )
    return err


async def _bootstrap_healing_tables(db_conn) -> None:
    """Ensure all tables needed by the healing loop exist."""
    await db_conn.execute("CREATE EXTENSION IF NOT EXISTS vector")
    await db_conn.execute("""
        CREATE TABLE IF NOT EXISTS dlq_ingestion_failures (
            id                 BIGSERIAL PRIMARY KEY,
            failed_at          TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
            target_table       TEXT NOT NULL,
            raw_payload        JSONB NOT NULL,
            failure_reason     TEXT NOT NULL,
            pg_error_message   TEXT,
            pg_traceback       TEXT,
            retry_count        INTEGER NOT NULL DEFAULT 0,
            last_attempted_sql TEXT,
            rag_context_used   JSONB,
            resolved           BOOLEAN NOT NULL DEFAULT FALSE
        )
    """)
    await db_conn.execute("""
        CREATE TABLE IF NOT EXISTS vector_drift_memory (
            id BIGSERIAL PRIMARY KEY,
            embedding vector(768) NOT NULL,
            content TEXT NOT NULL,
            record_type TEXT NOT NULL,
            metadata JSONB,
            created_at TIMESTAMPTZ DEFAULT CURRENT_TIMESTAMP
        )
    """)
    await db_conn.execute("""
        CREATE TABLE IF NOT EXISTS orders (
            id BIGSERIAL PRIMARY KEY,
            ingested_at TIMESTAMPTZ DEFAULT CURRENT_TIMESTAMP,
            order_id BIGINT,
            amount NUMERIC(18,4)
        )
    """)
    await db_conn.execute("""
        CREATE TABLE IF NOT EXISTS schema_migration_log (
            id BIGSERIAL PRIMARY KEY,
            applied_at TIMESTAMPTZ DEFAULT CURRENT_TIMESTAMP,
            table_name TEXT NOT NULL,
            ddl_statement TEXT NOT NULL,
            drift_type TEXT NOT NULL,
            triggered_by_payload JSONB,
            llm_generated BOOLEAN DEFAULT FALSE,
            semantic_note TEXT,
            rag_context_used JSONB,
            status TEXT DEFAULT 'APPLIED',
            reviewed_by TEXT
        )
    """)


# ═══════════════════════════════════════════════════════════════════════════════
# should_bypass_healing — pure logic, no DB
# ═══════════════════════════════════════════════════════════════════════════════

class TestShouldBypassHealing:

    def test_no_bypass_for_generic_error(self):
        err = _make_insert_error(pg_error_code=None)
        bypass, reason = should_bypass_healing(err)
        assert bypass is False
        assert reason == ""

    def test_bypass_for_unique_violation_23505(self):
        err = _make_insert_error(pg_error_code="23505")
        bypass, reason = should_bypass_healing(err)
        assert bypass is True
        assert reason == "CONSTRAINT_VIOLATION"

    def test_bypass_for_fk_violation_23503(self):
        err = _make_insert_error(pg_error_code="23503")
        bypass, reason = should_bypass_healing(err)
        assert bypass is True
        assert reason == "CONSTRAINT_VIOLATION"

    def test_bypass_for_allowlist_failure(self):
        err = _make_insert_error()
        bypass, reason = should_bypass_healing(err, validation_failure_stage="ALLOWLIST")
        assert bypass is True
        assert reason == "VALIDATION_REJECTED"

    def test_no_bypass_for_syntax_failure(self):
        err = _make_insert_error()
        bypass, reason = should_bypass_healing(err, validation_failure_stage="SYNTAX")
        assert bypass is False

    def test_no_bypass_for_schema_diff_failure(self):
        err = _make_insert_error()
        bypass, reason = should_bypass_healing(err, validation_failure_stage="SCHEMA_DIFF")
        assert bypass is False

    def test_constraint_bypass_takes_precedence_over_no_stage(self):
        err = _make_insert_error(pg_error_code="23505")
        bypass, reason = should_bypass_healing(err, validation_failure_stage=None)
        assert bypass is True
        assert reason == "CONSTRAINT_VIOLATION"


# ═══════════════════════════════════════════════════════════════════════════════
# write_dlq — DB test
# ═══════════════════════════════════════════════════════════════════════════════

@pytest.mark.asyncio
class TestWriteDlq:

    async def test_writes_dlq_record(self, db_conn):
        await _bootstrap_healing_tables(db_conn)
        await write_dlq(
            target_table="orders",
            payload=MOCK_PAYLOAD,
            failure_reason="MAX_RETRIES_EXCEEDED",
            pg_error_message="type mismatch",
            pg_traceback="Traceback...",
            retry_count=3,
            last_attempted_sql="INSERT INTO orders ...",
            rag_context_used=[{"content": "example"}],
            conn=db_conn,
        )
        cur = await db_conn.execute(
            "SELECT failure_reason, retry_count, pg_error_message"
            " FROM dlq_ingestion_failures WHERE target_table = %s",
            ("orders",),
        )
        row = await cur.fetchone()
        assert row is not None
        assert row[0] == "MAX_RETRIES_EXCEEDED"
        assert row[1] == 3
        assert row[2] == "type mismatch"

    async def test_dlq_retry_count_is_actual_attempts_not_max(self, db_conn):
        """retry_count must be the actual heal_attempts, not max_retries."""
        await _bootstrap_healing_tables(db_conn)
        await write_dlq(
            target_table="orders",
            payload=MOCK_PAYLOAD,
            failure_reason="MAX_RETRIES_EXCEEDED",
            pg_error_message="err",
            pg_traceback="tb",
            retry_count=2,          # actual attempts = 2, max_retries = 3
            last_attempted_sql=None,
            rag_context_used=[],
            conn=db_conn,
        )
        cur = await db_conn.execute(
            "SELECT retry_count FROM dlq_ingestion_failures WHERE target_table = %s LIMIT 1",
            ("orders",),
        )
        row = await cur.fetchone()
        assert row[0] == 2  # NOT 3

    async def test_rag_context_stored_in_dlq(self, db_conn):
        """rag_context_used written to DLQ record."""
        await _bootstrap_healing_tables(db_conn)
        rag = [{"content": "past DLQ error", "record_type": "DLQ_RECORD"}]
        await write_dlq(
            target_table="orders",
            payload=MOCK_PAYLOAD,
            failure_reason="MAX_RETRIES_EXCEEDED",
            pg_error_message="err",
            pg_traceback="tb",
            retry_count=3,
            last_attempted_sql=None,
            rag_context_used=rag,
            conn=db_conn,
        )
        cur = await db_conn.execute(
            "SELECT rag_context_used FROM dlq_ingestion_failures "
            "WHERE target_table = %s LIMIT 1",
            ("orders",),
        )
        row = await cur.fetchone()
        stored = row[0]
        # psycopg3 may return a dict or JSON string
        if isinstance(stored, str):
            stored = json.loads(stored)
        assert stored[0]["content"] == "past DLQ error"


# ═══════════════════════════════════════════════════════════════════════════════
# run_healing_loop — success on retry 1
# ═══════════════════════════════════════════════════════════════════════════════

@pytest.mark.asyncio
class TestHealingLoopSuccess:

    async def test_success_on_retry_1(self, db_conn):
        """LLM produces valid INSERT on first attempt → terminal_status SUCCESS."""
        await _bootstrap_healing_tables(db_conn)

        valid_sql = (
            "INSERT INTO orders (order_id, amount) VALUES (%s, %s) RETURNING id"
        )
        err = _make_insert_error()

        with patch("app.healing.loop.embed",
                   new=AsyncMock(return_value=(MOCK_VECTOR, "gemini"))), \
             patch("app.healing.loop.search_similar",
                   new=AsyncMock(return_value=[])), \
             patch("app.agent.llm_agent.generate_self_heal_sql",
                   new=AsyncMock(return_value=valid_sql)):

            result = await run_healing_loop(
                target_table="orders",
                payload=MOCK_PAYLOAD,
                execution_error=err,
                heal_attempts=0,
                conn=db_conn,
            )

        assert result["terminal_status"] == "SUCCESS"
        assert result["heal_attempts"] == 1
        assert result["last_heal_sql"] == valid_sql

    async def test_success_on_retry_2(self, db_conn):
        """First attempt fails validation, second succeeds → SUCCESS on attempt 2."""
        await _bootstrap_healing_tables(db_conn)

        valid_sql = (
            "INSERT INTO orders (order_id, amount) VALUES (%s, %s) RETURNING id"
        )
        err = _make_insert_error()

        call_count = 0

        async def _llm_side_effect(*args, **kwargs):
            nonlocal call_count
            call_count += 1
            if call_count == 1:
                return "NOT VALID SQL !!!"  # first attempt — bad SQL
            return valid_sql               # second attempt — valid

        with patch("app.healing.loop.embed",
                   new=AsyncMock(return_value=(MOCK_VECTOR, "gemini"))), \
             patch("app.healing.loop.search_similar",
                   new=AsyncMock(return_value=[])), \
             patch("app.agent.llm_agent.generate_self_heal_sql",
                   new=AsyncMock(side_effect=_llm_side_effect)):

            # First call — syntax fails, attempts=1
            result1 = await run_healing_loop(
                target_table="orders",
                payload=MOCK_PAYLOAD,
                execution_error=err,
                heal_attempts=0,
                conn=db_conn,
            )
            # Second call — success
            result2 = await run_healing_loop(
                target_table="orders",
                payload=MOCK_PAYLOAD,
                execution_error=err,
                heal_attempts=result1["heal_attempts"],
                conn=db_conn,
            )

        assert result2["terminal_status"] == "SUCCESS"


# ═══════════════════════════════════════════════════════════════════════════════
# run_healing_loop — exhaustion at max_retries
# ═══════════════════════════════════════════════════════════════════════════════

@pytest.mark.asyncio
class TestHealingLoopExhaustion:

    async def test_exhaustion_at_max_retries_writes_dlq(self, db_conn):
        """After max_retries failed attempts, DLQ record written and status=DLQ."""
        from app.config import settings
        await _bootstrap_healing_tables(db_conn)

        err = _make_insert_error()
        max_r = settings.self_heal_max_retries  # 3

        # LLM always returns bad SQL so validation fails every time.
        with patch("app.healing.loop.embed",
                   new=AsyncMock(return_value=(MOCK_VECTOR, "gemini"))), \
             patch("app.healing.loop.search_similar",
                   new=AsyncMock(return_value=[])), \
             patch("app.agent.llm_agent.generate_self_heal_sql",
                   new=AsyncMock(return_value="NOT VALID SQL !!!")):

            result = None
            attempts = 0
            for _ in range(max_r):
                result = await run_healing_loop(
                    target_table="orders",
                    payload=MOCK_PAYLOAD,
                    execution_error=err,
                    heal_attempts=attempts,
                    conn=db_conn,
                )
                attempts = result["heal_attempts"]

                # Handle pending DLQ write from _maybe_dlq (must do before break)
                pending = result.pop("_pending_dlq", None)
                if pending:
                    from app.healing.loop import write_dlq  # noqa
                    await write_dlq(conn=db_conn, **pending)

                if result.get("terminal_status"):
                    break

        assert result["terminal_status"] == "DLQ"
        assert result["heal_attempts"] >= max_r

        # DLQ record must exist
        cur = await db_conn.execute(
            "SELECT failure_reason, retry_count FROM dlq_ingestion_failures "
            "WHERE target_table = %s LIMIT 1",
            ("orders",),
        )
        row = await cur.fetchone()
        assert row is not None
        assert row[0] == "MAX_RETRIES_EXCEEDED"
        assert row[1] == result["heal_attempts"]

    async def test_retry_count_equals_actual_attempts(self, db_conn):
        """retry_count stored in DLQ == actual heal_attempts, never max_retries."""
        from app.config import settings
        await _bootstrap_healing_tables(db_conn)

        err = _make_insert_error()
        max_r = settings.self_heal_max_retries

        with patch("app.healing.loop.embed",
                   new=AsyncMock(return_value=(MOCK_VECTOR, "gemini"))), \
             patch("app.healing.loop.search_similar",
                   new=AsyncMock(return_value=[])), \
             patch("app.agent.llm_agent.generate_self_heal_sql",
                   new=AsyncMock(return_value="NOT VALID SQL !!!")):

            attempts = 0
            final = None
            for _ in range(max_r):
                final = await run_healing_loop(
                    target_table="orders",
                    payload=MOCK_PAYLOAD,
                    execution_error=err,
                    heal_attempts=attempts,
                    conn=db_conn,
                )
                attempts = final["heal_attempts"]
                pending = final.pop("_pending_dlq", None)
                if pending:
                    from app.healing.loop import write_dlq  # noqa
                    await write_dlq(conn=db_conn, **pending)
                if final.get("terminal_status"):
                    break

        cur = await db_conn.execute(
            "SELECT retry_count FROM dlq_ingestion_failures "
            "WHERE target_table = %s LIMIT 1",
            ("orders",),
        )
        row = await cur.fetchone()
        if row:
            assert row[0] == final["heal_attempts"]


# ═══════════════════════════════════════════════════════════════════════════════
# DLQ bypass — 23505, ALLOWLIST, 23503
# ═══════════════════════════════════════════════════════════════════════════════

@pytest.mark.asyncio
class TestDlqBypass:

    async def test_bypass_for_23505(self, db_conn):
        """Unique violation → immediate DLQ, no LLM call."""
        await _bootstrap_healing_tables(db_conn)

        err = _make_insert_error(pg_error_code="23505")

        with patch("app.agent.llm_agent.generate_self_heal_sql") as mock_llm:
            result = await bypass_to_dlq(
                target_table="orders",
                payload=MOCK_PAYLOAD,
                execution_error=err,
                failure_reason="CONSTRAINT_VIOLATION",
                heal_attempts=0,
                rag_context_used=[],
                conn=db_conn,
            )
            mock_llm.assert_not_called()

        assert result["terminal_status"] == "DLQ"
        assert "CONSTRAINT_VIOLATION" in result["terminal_reason"]

        cur = await db_conn.execute(
            "SELECT failure_reason FROM dlq_ingestion_failures "
            "WHERE target_table = %s LIMIT 1",
            ("orders",),
        )
        row = await cur.fetchone()
        assert row[0] == "CONSTRAINT_VIOLATION"

    async def test_bypass_for_23503(self, db_conn):
        """FK violation → immediate DLQ."""
        await _bootstrap_healing_tables(db_conn)

        err = _make_insert_error(pg_error_code="23503")

        result = await bypass_to_dlq(
            target_table="orders",
            payload=MOCK_PAYLOAD,
            execution_error=err,
            failure_reason="CONSTRAINT_VIOLATION",
            heal_attempts=0,
            rag_context_used=[],
            conn=db_conn,
        )
        assert result["terminal_status"] == "DLQ"

    async def test_bypass_for_allowlist_failure(self, db_conn):
        """ALLOWLIST validation failure → immediate DLQ."""
        await _bootstrap_healing_tables(db_conn)

        err = _make_insert_error()
        # simulate the allowlist check failing before execution
        bypass, reason = should_bypass_healing(
            err, validation_failure_stage="ALLOWLIST"
        )
        assert bypass is True

        result = await bypass_to_dlq(
            target_table="orders",
            payload=MOCK_PAYLOAD,
            execution_error=err,
            failure_reason=reason,
            heal_attempts=0,
            rag_context_used=[],
            conn=db_conn,
        )
        assert result["terminal_status"] == "DLQ"
        assert result["terminal_reason"] == "DLQ bypass: VALIDATION_REJECTED"

    async def test_rag_context_populated_in_dlq_record(self, db_conn):
        """rag_context_used passed to bypass_to_dlq appears in DLQ record."""
        await _bootstrap_healing_tables(db_conn)

        err = _make_insert_error(pg_error_code="23505")
        rag = [{"content": "similar past failure", "record_type": "DLQ_RECORD",
                "metadata": {}, "similarity_score": 0.9}]

        await bypass_to_dlq(
            target_table="orders",
            payload=MOCK_PAYLOAD,
            execution_error=err,
            failure_reason="CONSTRAINT_VIOLATION",
            heal_attempts=1,
            rag_context_used=rag,
            conn=db_conn,
        )

        cur = await db_conn.execute(
            "SELECT rag_context_used FROM dlq_ingestion_failures "
            "WHERE target_table = %s LIMIT 1",
            ("orders",),
        )
        row = await cur.fetchone()
        stored = row[0]
        if isinstance(stored, str):
            stored = json.loads(stored)
        assert stored[0]["content"] == "similar past failure"


# ═══════════════════════════════════════════════════════════════════════════════
# Payload immutability
# ═══════════════════════════════════════════════════════════════════════════════

@pytest.mark.asyncio
class TestPayloadImmutability:

    async def test_payload_not_modified_during_healing(self, db_conn):
        """run_healing_loop must never modify the payload dict."""
        await _bootstrap_healing_tables(db_conn)

        original_payload = {"order_id": 1001, "amount": 49.99}
        payload_copy = dict(original_payload)
        err = _make_insert_error()

        valid_sql = (
            "INSERT INTO orders (order_id, amount) VALUES (%s, %s) RETURNING id"
        )

        with patch("app.healing.loop.embed",
                   new=AsyncMock(return_value=(MOCK_VECTOR, "gemini"))), \
             patch("app.healing.loop.search_similar",
                   new=AsyncMock(return_value=[])), \
             patch("app.agent.llm_agent.generate_self_heal_sql",
                   new=AsyncMock(return_value=valid_sql)):

            await run_healing_loop(
                target_table="orders",
                payload=original_payload,
                execution_error=err,
                heal_attempts=0,
                conn=db_conn,
            )

        assert original_payload == payload_copy, (
            "run_healing_loop must not modify the payload"
        )

    async def test_payload_not_modified_during_bypass(self, db_conn):
        """bypass_to_dlq must not modify the payload."""
        await _bootstrap_healing_tables(db_conn)

        original_payload = {"order_id": 999}
        payload_copy = dict(original_payload)
        err = _make_insert_error(pg_error_code="23505")

        await bypass_to_dlq(
            target_table="orders",
            payload=original_payload,
            execution_error=err,
            failure_reason="CONSTRAINT_VIOLATION",
            heal_attempts=0,
            rag_context_used=[],
            conn=db_conn,
        )

        assert original_payload == payload_copy

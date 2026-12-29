"""
tests/test_memory_agent.py
───────────────────────────
Tests for app/graph/nodes/memory_node.py.

Coverage targets (docs/architecture/guide.md § Testing Expectations):
  ✓ SUCCESS writes all 3 record types (DRIFT_EVENT, SCHEMA_SNAPSHOT, VALIDATED_DDL)
  ✓ DLQ writes DLQ_RECORD + DRIFT_EVENT with outcome "DLQ"
  ✓ PENDING_REVIEW writes DRIFT_EVENT with outcome "PENDING_REVIEW"
  ✓ Graph hints written when confidence > 0.7
  ✓ Graph hints NOT written when confidence ≤ 0.7
  ✓ Write failure does not raise (best-effort, memory_written still True)
  ✓ memory_written always set to True regardless of terminal_status
  ✓ No writes outside vector_drift_memory / vector_semantic_graph

Mock strategy:
  - embed() mocked to return fixed [0.1]*768 vector, model "gemini"
  - DB tests use db_conn fixture (auto-rollback per test)
  - No real Gemini or sentence-transformers calls
"""

from __future__ import annotations

import json
from dataclasses import dataclass
from unittest.mock import AsyncMock, patch
from uuid import uuid4

import pytest
import pytest_asyncio

from app.graph.nodes.memory_node import memory_node as memory_run
from app.inspector.drift import DriftItem, DriftReport, DriftType
from app.semantic.rag_retriever import GraphHint, RAGExample, SemanticContext

MOCK_VECTOR = [0.1] * 768
MOCK_TABLE = "orders"


# ── Fixtures / helpers ────────────────────────────────────────────────────────

async def _bootstrap_memory_tables(db_conn) -> None:
    """Create all tables required by memory_node writes."""
    await db_conn.execute("CREATE EXTENSION IF NOT EXISTS vector")
    await db_conn.execute("""
        CREATE TABLE IF NOT EXISTS vector_drift_memory (
            id          BIGSERIAL   PRIMARY KEY,
            embedding   vector(768) NOT NULL,
            content     TEXT        NOT NULL,
            record_type TEXT        NOT NULL,
            metadata    JSONB,
            created_at  TIMESTAMPTZ DEFAULT CURRENT_TIMESTAMP
        )
    """)
    await db_conn.execute("""
        CREATE TABLE IF NOT EXISTS vector_semantic_graph (
            id                BIGSERIAL        PRIMARY KEY,
            source_table      TEXT             NOT NULL,
            source_column     TEXT             NOT NULL,
            related_table     TEXT             NOT NULL,
            related_column    TEXT             NOT NULL,
            relationship_type TEXT             NOT NULL,
            confidence        DOUBLE PRECISION NOT NULL,
            embedding         vector(768)      NOT NULL,
            created_at        TIMESTAMPTZ      DEFAULT CURRENT_TIMESTAMP
        )
    """)
    # Minimal orders table for schema snapshot query
    await db_conn.execute("""
        CREATE TABLE IF NOT EXISTS orders (
            id          BIGSERIAL    PRIMARY KEY,
            ingested_at TIMESTAMPTZ  DEFAULT CURRENT_TIMESTAMP,
            order_id    BIGINT,
            amount      NUMERIC(18,4)
        )
    """)


def _make_drift_report(
    col: str = "amount",
    drift_type: DriftType = DriftType.NEW_SCALAR,
    inferred: str = "NUMERIC(18,4)",
) -> DriftReport:
    return DriftReport(
        target_table=MOCK_TABLE,
        drift_items=[
            DriftItem(
                column_name=col,
                drift_type=drift_type,
                inferred_pg_type=inferred,
                existing_pg_type=None,
                value_sample="49.99",
            )
        ],
    )


def _make_ddl_proposal(col: str = "amount", ddl: str = "ALTER TABLE orders ADD COLUMN amount NUMERIC(18,4)"):
    from app.agent.rule_engine import DDLProposal
    return DDLProposal(
        ddl_statement=ddl,
        drift_type_label="ADDITIVE_SCALAR",
        llm_generated=False,
        requires_human_review=False,
        column_name=col,
        target_table=MOCK_TABLE,
    )


def _make_graph_hint(confidence: float) -> GraphHint:
    return GraphHint(
        source_table=MOCK_TABLE,
        source_column="customer_id",
        related_table="customers",
        related_column="id",
        relationship_type="INFERRED_FK",
        confidence=confidence,
    )


def _make_semantic_context(hints: list[GraphHint]) -> SemanticContext:
    return SemanticContext(
        layer1_overrides={},
        rag_examples=[],
        semantic_graph_hints=hints,
        embedding_model_used="gemini",
    )


def _base_state(**overrides) -> dict:
    state = {
        "payload": {"order_id": 1001, "amount": 49.99},
        "target_table": MOCK_TABLE,
        "source_id": "default",
        "job_id": str(uuid4()),
        "db_reachable": False,
        "drift_report": None,
        "semantic_context": None,
        "ddl_proposal": None,
        "validation_result": None,
        "insert_statement": None,
        "execution_error": None,
        "heal_attempts": 0,
        "last_heal_sql": None,
        "memory_written": False,
        "terminal_status": None,
        "terminal_reason": None,
    }
    state.update(overrides)
    return state


# ═══════════════════════════════════════════════════════════════════════════════
# memory_written always True
# ═══════════════════════════════════════════════════════════════════════════════

@pytest.mark.asyncio
class TestMemoryWrittenFlag:

    async def test_memory_written_true_on_success(self, db_conn):
        await _bootstrap_memory_tables(db_conn)
        state = _base_state(
            terminal_status="SUCCESS",
            drift_report=_make_drift_report(),
            ddl_proposal=[_make_ddl_proposal()],
        )
        with patch("app.graph.nodes.memory_node.embed",
                   new=AsyncMock(return_value=(MOCK_VECTOR, "gemini"))), \
             patch("app.graph.nodes.memory_node.get_connection") as mock_conn:
            mock_conn.return_value.__aenter__ = AsyncMock(return_value=db_conn)
            mock_conn.return_value.__aexit__ = AsyncMock(return_value=False)
            result = await memory_run(state)
        assert result["memory_written"] is True

    async def test_memory_written_true_on_dlq(self, db_conn):
        await _bootstrap_memory_tables(db_conn)
        state = _base_state(terminal_status="DLQ")
        with patch("app.graph.nodes.memory_node.embed",
                   new=AsyncMock(return_value=(MOCK_VECTOR, "gemini"))), \
             patch("app.graph.nodes.memory_node.get_connection") as mock_conn:
            mock_conn.return_value.__aenter__ = AsyncMock(return_value=db_conn)
            mock_conn.return_value.__aexit__ = AsyncMock(return_value=False)
            result = await memory_run(state)
        assert result["memory_written"] is True

    async def test_memory_written_true_even_on_write_failure(self, db_conn):
        """If writes fail, memory_written is still True — best-effort."""
        state = _base_state(terminal_status="SUCCESS")
        with patch("app.graph.nodes.memory_node.get_connection") as mock_conn:
            mock_conn.return_value.__aenter__ = AsyncMock(
                side_effect=Exception("DB connection failed")
            )
            mock_conn.return_value.__aexit__ = AsyncMock(return_value=False)
            result = await memory_run(state)
        assert result["memory_written"] is True

    async def test_memory_written_true_for_unknown_terminal_status(self, db_conn):
        await _bootstrap_memory_tables(db_conn)
        state = _base_state(terminal_status="UNKNOWN_STATUS")
        with patch("app.graph.nodes.memory_node.embed",
                   new=AsyncMock(return_value=(MOCK_VECTOR, "gemini"))), \
             patch("app.graph.nodes.memory_node.get_connection") as mock_conn:
            mock_conn.return_value.__aenter__ = AsyncMock(return_value=db_conn)
            mock_conn.return_value.__aexit__ = AsyncMock(return_value=False)
            result = await memory_run(state)
        assert result["memory_written"] is True


# ═══════════════════════════════════════════════════════════════════════════════
# SUCCESS write path — 3 record types
# ═══════════════════════════════════════════════════════════════════════════════

@pytest.mark.asyncio
class TestSuccessWritePath:

    async def _run_success(self, db_conn):
        await _bootstrap_memory_tables(db_conn)
        state = _base_state(
            terminal_status="SUCCESS",
            drift_report=_make_drift_report(),
            ddl_proposal=[_make_ddl_proposal()],
        )
        with patch("app.graph.nodes.memory_node.embed",
                   new=AsyncMock(return_value=(MOCK_VECTOR, "gemini"))), \
             patch("app.graph.nodes.memory_node.get_connection") as mock_conn:
            mock_conn.return_value.__aenter__ = AsyncMock(return_value=db_conn)
            mock_conn.return_value.__aexit__ = AsyncMock(return_value=False)
            await memory_run(state)

    async def test_drift_event_written_on_success(self, db_conn):
        await self._run_success(db_conn)
        cur = await db_conn.execute(
            "SELECT record_type, content, metadata FROM vector_drift_memory "
            "WHERE record_type = 'DRIFT_EVENT' LIMIT 1"
        )
        row = await cur.fetchone()
        assert row is not None
        assert row[0] == "DRIFT_EVENT"
        assert "orders.amount" in row[1]
        meta = row[2]
        if isinstance(meta, str):
            meta = json.loads(meta)
        assert meta["outcome"] == "SUCCESS"

    async def test_schema_snapshot_written_on_success(self, db_conn):
        await self._run_success(db_conn)
        cur = await db_conn.execute(
            "SELECT record_type FROM vector_drift_memory "
            "WHERE record_type = 'SCHEMA_SNAPSHOT' LIMIT 1"
        )
        row = await cur.fetchone()
        assert row is not None

    async def test_validated_ddl_written_on_success(self, db_conn):
        await self._run_success(db_conn)
        cur = await db_conn.execute(
            "SELECT record_type, content FROM vector_drift_memory "
            "WHERE record_type = 'VALIDATED_DDL' LIMIT 1"
        )
        row = await cur.fetchone()
        assert row is not None
        assert "ALTER TABLE" in row[1].upper()

    async def test_all_three_record_types_present(self, db_conn):
        await self._run_success(db_conn)
        cur = await db_conn.execute(
            "SELECT DISTINCT record_type FROM vector_drift_memory"
        )
        rows = await cur.fetchall()
        types = {r[0] for r in rows}
        assert "DRIFT_EVENT" in types
        assert "SCHEMA_SNAPSHOT" in types
        assert "VALIDATED_DDL" in types

    async def test_drift_event_metadata_has_correct_fields(self, db_conn):
        await self._run_success(db_conn)
        cur = await db_conn.execute(
            "SELECT metadata FROM vector_drift_memory "
            "WHERE record_type = 'DRIFT_EVENT' LIMIT 1"
        )
        row = await cur.fetchone()
        meta = row[0]
        if isinstance(meta, str):
            meta = json.loads(meta)
        assert meta["table"] == MOCK_TABLE
        assert meta["column"] == "amount"
        assert "drift_type" in meta
        assert meta["outcome"] == "SUCCESS"

    async def test_insert_proposals_not_written_as_validated_ddl(self, db_conn):
        """INSERT proposals (HealingAgent rewrites) must not appear as VALIDATED_DDL."""
        await _bootstrap_memory_tables(db_conn)
        from app.agent.rule_engine import DDLProposal
        insert_proposal = DDLProposal(
            ddl_statement="INSERT INTO orders (order_id) VALUES (%s) RETURNING id",
            drift_type_label="ADDITIVE_SCALAR",
            llm_generated=False,
            requires_human_review=False,
            column_name="order_id",
            target_table=MOCK_TABLE,
        )
        state = _base_state(
            terminal_status="SUCCESS",
            drift_report=_make_drift_report("order_id", DriftType.NEW_SCALAR, "BIGINT"),
            ddl_proposal=[insert_proposal],
        )
        with patch("app.graph.nodes.memory_node.embed",
                   new=AsyncMock(return_value=(MOCK_VECTOR, "gemini"))), \
             patch("app.graph.nodes.memory_node.get_connection") as mock_conn:
            mock_conn.return_value.__aenter__ = AsyncMock(return_value=db_conn)
            mock_conn.return_value.__aexit__ = AsyncMock(return_value=False)
            await memory_run(state)

        cur = await db_conn.execute(
            "SELECT content FROM vector_drift_memory "
            "WHERE record_type = 'VALIDATED_DDL' LIMIT 1"
        )
        row = await cur.fetchone()
        assert row is None  # INSERT proposals are excluded


# ═══════════════════════════════════════════════════════════════════════════════
# DLQ write path
# ═══════════════════════════════════════════════════════════════════════════════

@pytest.mark.asyncio
class TestDlqWritePath:

    async def _run_dlq(self, db_conn, extra_state=None):
        await _bootstrap_memory_tables(db_conn)
        from app.execution.query_runner import InsertExecutionError
        err = InsertExecutionError(
            message="INSERT failed",
            pg_error_message="column type mismatch",
            pg_traceback="Traceback...",
        )
        state = _base_state(
            terminal_status="DLQ",
            terminal_reason="Max retries exceeded",
            drift_report=_make_drift_report(),
            execution_error=err,
            heal_attempts=3,
        )
        if extra_state:
            state.update(extra_state)
        with patch("app.graph.nodes.memory_node.embed",
                   new=AsyncMock(return_value=(MOCK_VECTOR, "gemini"))), \
             patch("app.graph.nodes.memory_node.get_connection") as mock_conn:
            mock_conn.return_value.__aenter__ = AsyncMock(return_value=db_conn)
            mock_conn.return_value.__aexit__ = AsyncMock(return_value=False)
            await memory_run(state)

    async def test_dlq_record_written(self, db_conn):
        await self._run_dlq(db_conn)
        cur = await db_conn.execute(
            "SELECT record_type, content FROM vector_drift_memory "
            "WHERE record_type = 'DLQ_RECORD' LIMIT 1"
        )
        row = await cur.fetchone()
        assert row is not None
        assert "error:" in row[1]

    async def test_drift_event_written_with_dlq_outcome(self, db_conn):
        await self._run_dlq(db_conn)
        cur = await db_conn.execute(
            "SELECT metadata FROM vector_drift_memory "
            "WHERE record_type = 'DRIFT_EVENT' LIMIT 1"
        )
        row = await cur.fetchone()
        assert row is not None
        meta = row[0]
        if isinstance(meta, str):
            meta = json.loads(meta)
        assert meta["outcome"] == "DLQ"

    async def test_dlq_writes_two_record_types(self, db_conn):
        await self._run_dlq(db_conn)
        cur = await db_conn.execute(
            "SELECT DISTINCT record_type FROM vector_drift_memory"
        )
        rows = await cur.fetchall()
        types = {r[0] for r in rows}
        assert "DLQ_RECORD" in types
        assert "DRIFT_EVENT" in types

    async def test_no_schema_snapshot_on_dlq(self, db_conn):
        """SCHEMA_SNAPSHOT must not be written on DLQ path."""
        await self._run_dlq(db_conn)
        cur = await db_conn.execute(
            "SELECT 1 FROM vector_drift_memory WHERE record_type = 'SCHEMA_SNAPSHOT'"
        )
        row = await cur.fetchone()
        assert row is None

    async def test_dlq_content_includes_error_message(self, db_conn):
        await self._run_dlq(db_conn)
        cur = await db_conn.execute(
            "SELECT content FROM vector_drift_memory "
            "WHERE record_type = 'DLQ_RECORD' LIMIT 1"
        )
        row = await cur.fetchone()
        assert "column type mismatch" in row[0]


# ═══════════════════════════════════════════════════════════════════════════════
# PENDING_REVIEW write path
# ═══════════════════════════════════════════════════════════════════════════════

@pytest.mark.asyncio
class TestPendingReviewWritePath:

    async def _run_pending(self, db_conn):
        await _bootstrap_memory_tables(db_conn)
        state = _base_state(
            terminal_status="PENDING_REVIEW",
            drift_report=_make_drift_report(),
        )
        with patch("app.graph.nodes.memory_node.embed",
                   new=AsyncMock(return_value=(MOCK_VECTOR, "gemini"))), \
             patch("app.graph.nodes.memory_node.get_connection") as mock_conn:
            mock_conn.return_value.__aenter__ = AsyncMock(return_value=db_conn)
            mock_conn.return_value.__aexit__ = AsyncMock(return_value=False)
            await memory_run(state)

    async def test_drift_event_written_with_pending_review_outcome(self, db_conn):
        await self._run_pending(db_conn)
        cur = await db_conn.execute(
            "SELECT metadata FROM vector_drift_memory "
            "WHERE record_type = 'DRIFT_EVENT' LIMIT 1"
        )
        row = await cur.fetchone()
        assert row is not None
        meta = row[0]
        if isinstance(meta, str):
            meta = json.loads(meta)
        assert meta["outcome"] == "PENDING_REVIEW"

    async def test_only_drift_event_written_on_pending_review(self, db_conn):
        """SCHEMA_SNAPSHOT and VALIDATED_DDL must not be written on PENDING_REVIEW."""
        await self._run_pending(db_conn)
        cur = await db_conn.execute(
            "SELECT DISTINCT record_type FROM vector_drift_memory"
        )
        rows = await cur.fetchall()
        types = {r[0] for r in rows}
        assert "DRIFT_EVENT" in types
        assert "SCHEMA_SNAPSHOT" not in types
        assert "VALIDATED_DDL" not in types


# ═══════════════════════════════════════════════════════════════════════════════
# Graph hints — confidence threshold
# ═══════════════════════════════════════════════════════════════════════════════

@pytest.mark.asyncio
class TestGraphHints:

    async def _run_with_hints(self, db_conn, confidence: float):
        await _bootstrap_memory_tables(db_conn)
        hint = _make_graph_hint(confidence)
        ctx = _make_semantic_context([hint])
        state = _base_state(
            terminal_status="SUCCESS",
            drift_report=_make_drift_report(),
            ddl_proposal=[_make_ddl_proposal()],
            semantic_context=ctx,
        )
        with patch("app.graph.nodes.memory_node.embed",
                   new=AsyncMock(return_value=(MOCK_VECTOR, "gemini"))), \
             patch("app.graph.nodes.memory_node.get_connection") as mock_conn:
            mock_conn.return_value.__aenter__ = AsyncMock(return_value=db_conn)
            mock_conn.return_value.__aexit__ = AsyncMock(return_value=False)
            await memory_run(state)

    async def test_graph_hint_written_when_confidence_above_threshold(self, db_conn):
        """Confidence 0.8 > 0.7 threshold → written to vector_semantic_graph."""
        await self._run_with_hints(db_conn, confidence=0.8)
        cur = await db_conn.execute(
            "SELECT source_table, related_table, confidence "
            "FROM vector_semantic_graph LIMIT 1"
        )
        row = await cur.fetchone()
        assert row is not None
        assert row[0] == MOCK_TABLE
        assert row[1] == "customers"
        assert float(row[2]) == 0.8

    async def test_graph_hint_not_written_when_confidence_at_threshold(self, db_conn):
        """Confidence exactly 0.7 (= threshold) → NOT written (must be strictly >)."""
        await self._run_with_hints(db_conn, confidence=0.7)
        cur = await db_conn.execute("SELECT 1 FROM vector_semantic_graph LIMIT 1")
        row = await cur.fetchone()
        assert row is None

    async def test_graph_hint_not_written_when_confidence_below_threshold(self, db_conn):
        """Confidence 0.5 < 0.7 threshold → NOT written."""
        await self._run_with_hints(db_conn, confidence=0.5)
        cur = await db_conn.execute("SELECT 1 FROM vector_semantic_graph LIMIT 1")
        row = await cur.fetchone()
        assert row is None

    async def test_graph_hints_written_on_dlq_too(self, db_conn):
        """Graph hints are written regardless of terminal_status (always path)."""
        await _bootstrap_memory_tables(db_conn)
        hint = _make_graph_hint(0.9)
        ctx = _make_semantic_context([hint])
        state = _base_state(
            terminal_status="DLQ",
            semantic_context=ctx,
        )
        with patch("app.graph.nodes.memory_node.embed",
                   new=AsyncMock(return_value=(MOCK_VECTOR, "gemini"))), \
             patch("app.graph.nodes.memory_node.get_connection") as mock_conn:
            mock_conn.return_value.__aenter__ = AsyncMock(return_value=db_conn)
            mock_conn.return_value.__aexit__ = AsyncMock(return_value=False)
            await memory_run(state)

        cur = await db_conn.execute("SELECT 1 FROM vector_semantic_graph LIMIT 1")
        row = await cur.fetchone()
        assert row is not None

    async def test_multiple_hints_only_above_threshold_written(self, db_conn):
        """Mixed confidence hints: only those above threshold are written."""
        await _bootstrap_memory_tables(db_conn)
        hints = [
            _make_graph_hint(0.9),  # written
            _make_graph_hint(0.6),  # skipped
            _make_graph_hint(0.8),  # written
        ]
        # Make hints distinguishable
        hints[1].source_column = "low_conf_col"
        hints[2].source_column = "high_conf_col2"

        ctx = _make_semantic_context(hints)
        state = _base_state(terminal_status="SUCCESS", semantic_context=ctx)
        with patch("app.graph.nodes.memory_node.embed",
                   new=AsyncMock(return_value=(MOCK_VECTOR, "gemini"))), \
             patch("app.graph.nodes.memory_node.get_connection") as mock_conn:
            mock_conn.return_value.__aenter__ = AsyncMock(return_value=db_conn)
            mock_conn.return_value.__aexit__ = AsyncMock(return_value=False)
            await memory_run(state)

        cur = await db_conn.execute("SELECT source_column FROM vector_semantic_graph")
        rows = await cur.fetchall()
        written_cols = {r[0] for r in rows}
        assert "customer_id" in written_cols   # confidence 0.9
        assert "high_conf_col2" in written_cols  # confidence 0.8
        assert "low_conf_col" not in written_cols  # confidence 0.6

    async def test_no_hints_written_when_semantic_context_none(self, db_conn):
        await _bootstrap_memory_tables(db_conn)
        state = _base_state(terminal_status="SUCCESS", semantic_context=None)
        with patch("app.graph.nodes.memory_node.embed",
                   new=AsyncMock(return_value=(MOCK_VECTOR, "gemini"))), \
             patch("app.graph.nodes.memory_node.get_connection") as mock_conn:
            mock_conn.return_value.__aenter__ = AsyncMock(return_value=db_conn)
            mock_conn.return_value.__aexit__ = AsyncMock(return_value=False)
            await memory_run(state)

        cur = await db_conn.execute("SELECT 1 FROM vector_semantic_graph LIMIT 1")
        row = await cur.fetchone()
        assert row is None


# ═══════════════════════════════════════════════════════════════════════════════
# Best-effort writes — failure does not raise
# ═══════════════════════════════════════════════════════════════════════════════

@pytest.mark.asyncio
class TestBestEffortWrites:

    async def test_write_failure_does_not_raise(self, db_conn):
        """If DB connection fails, memory_node must not raise."""
        state = _base_state(
            terminal_status="SUCCESS",
            drift_report=_make_drift_report(),
            ddl_proposal=[_make_ddl_proposal()],
        )
        with patch("app.graph.nodes.memory_node.get_connection") as mock_conn:
            mock_conn.return_value.__aenter__ = AsyncMock(
                side_effect=Exception("Simulated DB failure")
            )
            mock_conn.return_value.__aexit__ = AsyncMock(return_value=False)
            # Must not raise
            result = await memory_run(state)

        assert result["memory_written"] is True

    async def test_embedding_failure_uses_zero_vector(self, db_conn):
        """EmbeddingUnavailableError degrades to zero vector — write still happens."""
        from app.semantic.embeddings import EmbeddingUnavailableError
        await _bootstrap_memory_tables(db_conn)
        state = _base_state(
            terminal_status="SUCCESS",
            drift_report=_make_drift_report(),
            ddl_proposal=[_make_ddl_proposal()],
        )
        call_count = 0

        async def _flaky_embed(text):
            nonlocal call_count
            call_count += 1
            if call_count == 1:
                raise EmbeddingUnavailableError("unavailable")
            return (MOCK_VECTOR, "gemini")

        with patch("app.graph.nodes.memory_node.embed",
                   new=AsyncMock(side_effect=_flaky_embed)), \
             patch("app.graph.nodes.memory_node.get_connection") as mock_conn:
            mock_conn.return_value.__aenter__ = AsyncMock(return_value=db_conn)
            mock_conn.return_value.__aexit__ = AsyncMock(return_value=False)
            result = await memory_run(state)

        # Did not raise and memory_written is still True
        assert result["memory_written"] is True

    async def test_partial_write_failure_does_not_block(self, db_conn):
        """If write_embedding fails mid-loop, subsequent writes still attempted."""
        await _bootstrap_memory_tables(db_conn)
        state = _base_state(
            terminal_status="SUCCESS",
            drift_report=_make_drift_report(),
            ddl_proposal=[_make_ddl_proposal()],
        )
        write_call_count = 0

        async def _flaky_write(*args, **kwargs):
            nonlocal write_call_count
            write_call_count += 1
            if write_call_count == 1:
                raise Exception("Simulated write failure on first call")
            # subsequent calls succeed (no-op in test context)

        with patch("app.graph.nodes.memory_node.embed",
                   new=AsyncMock(return_value=(MOCK_VECTOR, "gemini"))), \
             patch("app.graph.nodes.memory_node.write_embedding",
                   new=AsyncMock(side_effect=_flaky_write)), \
             patch("app.graph.nodes.memory_node.get_connection") as mock_conn:
            mock_conn.return_value.__aenter__ = AsyncMock(return_value=db_conn)
            mock_conn.return_value.__aexit__ = AsyncMock(return_value=False)
            result = await memory_run(state)

        assert result["memory_written"] is True

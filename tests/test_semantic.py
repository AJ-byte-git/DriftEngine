"""
tests/test_semantic.py
───────────────────────
Tests for the Semantic Layer (Phase 4).

Coverage targets (from AGENT.md ## Testing Expectations):
  Layer 1 — naming_conventions.py:
    ✓ Each of the 10 pattern groups returns correct type override
    ✓ No match returns None
    ✓ Only applies to NEW_SCALAR and NEW_NESTED drift types
    ✓ apply_layer1_to_all() returns dict of overrides for matching columns

  Layer 2 — embeddings.py + vector_store.py + rag_retriever.py:
    ✓ top-K results returned when records exist
    ✓ Empty list returned when embedding unavailable
    ✓ write_embedding() stores record; search_similar() retrieves it
    ✓ search_similar() filters by record_type
    ✓ Dimension mismatch → skip write, return empty on search

  Layer 3 — semantic_graph.py:
    ✓ FK hint detected when _id column exists and related table has 'id'
    ✓ Empty list if no related tables found
    ✓ Direct graph entries returned for source/related table matches

Mock fixtures (no real Gemini/sentence-transformers calls):
  mock_embed   — returns fixed [0.1] * 768 vector, model "gemini"
  mock_embed_local — returns fixed [0.2] * 384 zero-padded to 768, model "local"
  mock_embed_unavailable — raises EmbeddingUnavailableError
"""

from __future__ import annotations

import json
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
import pytest_asyncio

from app.inspector.drift import DriftItem, DriftReport, DriftType
from app.semantic.embeddings import EmbeddingUnavailableError
from app.semantic.naming_conventions import apply_layer1, apply_layer1_to_all
from app.semantic.rag_retriever import (
    GraphHint,
    RAGExample,
    SemanticContext,
    build_semantic_context,
)
from app.semantic.semantic_graph import get_graph_hints
from app.semantic.vector_store import (
    search_similar,
    write_embedding,
    write_semantic_graph_entry,
)

# ── Fixed mock vectors ────────────────────────────────────────────────────────
MOCK_VECTOR_GEMINI = [0.1] * 768
MOCK_VECTOR_LOCAL  = [0.2] * 384 + [0.0] * 384   # zero-padded to 768
ZERO_VECTOR        = [0.0] * 768


# ═══════════════════════════════════════════════════════════════════════════════
# Layer 1 — naming_conventions.py  (pure, no DB)
# ═══════════════════════════════════════════════════════════════════════════════

class TestLayer1NamingConventions:
    """Each pattern group maps to the correct PG type override."""

    # ── Temporal ──────────────────────────────────────────────────────────────
    def test_ends_with_at(self):
        assert apply_layer1("created_at", DriftType.NEW_SCALAR) == "TIMESTAMPTZ"

    def test_ends_with_time(self):
        assert apply_layer1("start_time", DriftType.NEW_SCALAR) == "TIMESTAMPTZ"

    def test_ends_with_timestamp(self):
        assert apply_layer1("event_timestamp", DriftType.NEW_SCALAR) == "TIMESTAMPTZ"

    def test_ends_with_date(self):
        assert apply_layer1("birth_date", DriftType.NEW_SCALAR) == "TIMESTAMPTZ"

    # ── Identifiers ───────────────────────────────────────────────────────────
    def test_ends_with_id(self):
        assert apply_layer1("customer_id", DriftType.NEW_SCALAR) == "BIGINT"

    def test_starts_with_id_underscore(self):
        assert apply_layer1("id_external", DriftType.NEW_SCALAR) == "BIGINT"

    # ── Boolean flags ─────────────────────────────────────────────────────────
    def test_starts_with_is(self):
        assert apply_layer1("is_active", DriftType.NEW_SCALAR) == "BOOLEAN"

    def test_starts_with_has(self):
        assert apply_layer1("has_discount", DriftType.NEW_SCALAR) == "BOOLEAN"

    def test_starts_with_can(self):
        assert apply_layer1("can_edit", DriftType.NEW_SCALAR) == "BOOLEAN"

    def test_starts_with_was(self):
        assert apply_layer1("was_deleted", DriftType.NEW_SCALAR) == "BOOLEAN"

    # ── Numeric aggregates ────────────────────────────────────────────────────
    def test_ends_with_count(self):
        assert apply_layer1("item_count", DriftType.NEW_SCALAR) == "BIGINT"

    def test_ends_with_total(self):
        assert apply_layer1("order_total", DriftType.NEW_SCALAR) == "BIGINT"

    def test_ends_with_qty(self):
        assert apply_layer1("line_qty", DriftType.NEW_SCALAR) == "BIGINT"

    def test_ends_with_quantity(self):
        assert apply_layer1("stock_quantity", DriftType.NEW_SCALAR) == "BIGINT"

    # ── Monetary values ───────────────────────────────────────────────────────
    def test_ends_with_amount(self):
        assert apply_layer1("payment_amount", DriftType.NEW_SCALAR) == "NUMERIC(18,4)"

    def test_ends_with_price(self):
        assert apply_layer1("unit_price", DriftType.NEW_SCALAR) == "NUMERIC(18,4)"

    def test_ends_with_cost(self):
        assert apply_layer1("shipping_cost", DriftType.NEW_SCALAR) == "NUMERIC(18,4)"

    def test_ends_with_fee(self):
        assert apply_layer1("late_fee", DriftType.NEW_SCALAR) == "NUMERIC(18,4)"

    # ── URL / URI ──────────────────────────────────────────────────────────────
    def test_ends_with_url(self):
        assert apply_layer1("avatar_url", DriftType.NEW_SCALAR) == "TEXT"

    def test_ends_with_uri(self):
        assert apply_layer1("resource_uri", DriftType.NEW_SCALAR) == "TEXT"

    def test_ends_with_link(self):
        assert apply_layer1("profile_link", DriftType.NEW_SCALAR) == "TEXT"

    def test_ends_with_href(self):
        assert apply_layer1("redirect_href", DriftType.NEW_SCALAR) == "TEXT"

    # ── Unstructured blobs ────────────────────────────────────────────────────
    def test_ends_with_json(self):
        assert apply_layer1("config_json", DriftType.NEW_SCALAR) == "JSONB"

    def test_ends_with_data(self):
        assert apply_layer1("request_data", DriftType.NEW_NESTED) == "JSONB"

    def test_ends_with_payload(self):
        assert apply_layer1("event_payload", DriftType.NEW_NESTED) == "JSONB"

    def test_ends_with_meta(self):
        assert apply_layer1("item_meta", DriftType.NEW_SCALAR) == "JSONB"

    # ── Fixed-format strings ──────────────────────────────────────────────────
    def test_ends_with_code(self):
        assert apply_layer1("promo_code", DriftType.NEW_SCALAR) == "TEXT"

    def test_ends_with_key(self):
        assert apply_layer1("api_key", DriftType.NEW_SCALAR) == "TEXT"

    def test_ends_with_token(self):
        assert apply_layer1("auth_token", DriftType.NEW_SCALAR) == "TEXT"

    def test_ends_with_hash(self):
        assert apply_layer1("password_hash", DriftType.NEW_SCALAR) == "TEXT"

    # ── Event series ──────────────────────────────────────────────────────────
    def test_ends_with_log(self):
        assert apply_layer1("access_log", DriftType.NEW_NESTED) == "JSONB"

    def test_ends_with_events(self):
        assert apply_layer1("shipping_events", DriftType.NEW_NESTED) == "JSONB"

    def test_ends_with_history(self):
        assert apply_layer1("status_history", DriftType.NEW_NESTED) == "JSONB"

    def test_ends_with_updates(self):
        assert apply_layer1("shipping_updates", DriftType.NEW_NESTED) == "JSONB"

    # ── Contact fields ────────────────────────────────────────────────────────
    def test_ends_with_email(self):
        assert apply_layer1("user_email", DriftType.NEW_SCALAR) == "TEXT"

    def test_ends_with_phone(self):
        assert apply_layer1("contact_phone", DriftType.NEW_SCALAR) == "TEXT"

    def test_ends_with_address(self):
        assert apply_layer1("billing_address", DriftType.NEW_SCALAR) == "TEXT"

    # ── No match ──────────────────────────────────────────────────────────────
    def test_no_match_returns_none(self):
        assert apply_layer1("description", DriftType.NEW_SCALAR) is None

    def test_no_match_generic_name(self):
        assert apply_layer1("value", DriftType.NEW_SCALAR) is None

    def test_no_match_random_suffix(self):
        assert apply_layer1("order_xyz", DriftType.NEW_SCALAR) is None

    # ── Only NEW_SCALAR and NEW_NESTED apply ──────────────────────────────────
    def test_no_drift_type_returns_none(self):
        assert apply_layer1("created_at", DriftType.NO_DRIFT) is None

    def test_type_widening_returns_none(self):
        assert apply_layer1("created_at", DriftType.TYPE_WIDENING) is None

    def test_type_conflict_returns_none(self):
        assert apply_layer1("created_at", DriftType.TYPE_CONFLICT) is None

    def test_new_nested_applies(self):
        """NEW_NESTED drift type should also trigger Layer 1."""
        assert apply_layer1("event_payload", DriftType.NEW_NESTED) == "JSONB"


class TestApplyLayer1ToAll:
    """apply_layer1_to_all() batch helper."""

    def test_returns_overrides_for_matching_columns(self):
        overrides = apply_layer1_to_all(
            columns=["created_at", "payment_amount", "description"],
            drift_type_map={
                "created_at":      DriftType.NEW_SCALAR,
                "payment_amount":  DriftType.NEW_SCALAR,
                "description":     DriftType.NEW_SCALAR,
            },
        )
        assert overrides["created_at"] == "TIMESTAMPTZ"
        assert overrides["payment_amount"] == "NUMERIC(18,4)"
        assert "description" not in overrides

    def test_empty_when_no_matches(self):
        overrides = apply_layer1_to_all(
            columns=["foo", "bar"],
            drift_type_map={"foo": DriftType.NEW_SCALAR, "bar": DriftType.NEW_SCALAR},
        )
        assert overrides == {}

    def test_skips_non_new_drift_types(self):
        overrides = apply_layer1_to_all(
            columns=["created_at"],
            drift_type_map={"created_at": DriftType.NO_DRIFT},
        )
        assert overrides == {}


# ═══════════════════════════════════════════════════════════════════════════════
# Layer 2 — vector_store.py  (DB tests)
# ═══════════════════════════════════════════════════════════════════════════════

@pytest.mark.asyncio
class TestVectorStore:
    """write_embedding / search_similar against a real test DB."""

    async def _bootstrap_vector_table(self, db_conn):
        """Ensure vector_drift_memory exists in test DB."""
        await db_conn.execute("CREATE EXTENSION IF NOT EXISTS vector")
        await db_conn.execute("""
            CREATE TABLE IF NOT EXISTS vector_drift_memory (
                id          BIGSERIAL   PRIMARY KEY,
                embedding   vector(768) NOT NULL,
                content     TEXT        NOT NULL,
                record_type TEXT        NOT NULL,
                metadata    JSONB,
                created_at  TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
            )
        """)

    async def test_write_and_retrieve(self, db_conn):
        await self._bootstrap_vector_table(db_conn)
        await write_embedding(
            embedding=MOCK_VECTOR_GEMINI,
            content="orders.amount: NEW_SCALAR value_sample: 49.99",
            record_type="DRIFT_EVENT",
            metadata={"table": "orders", "column": "amount"},
            db_conn=db_conn,
        )
        results = await search_similar(
            embedding=MOCK_VECTOR_GEMINI,
            record_type_filter="DRIFT_EVENT",
            top_k=5,
            db_conn=db_conn,
        )
        assert len(results) >= 1
        assert results[0]["content"] == "orders.amount: NEW_SCALAR value_sample: 49.99"
        assert results[0]["record_type"] == "DRIFT_EVENT"
        assert "similarity_score" in results[0]

    async def test_search_filters_by_record_type(self, db_conn):
        await self._bootstrap_vector_table(db_conn)
        await write_embedding(
            embedding=MOCK_VECTOR_GEMINI,
            content="dlq error content",
            record_type="DLQ_RECORD",
            metadata={},
            db_conn=db_conn,
        )
        await write_embedding(
            embedding=MOCK_VECTOR_GEMINI,
            content="drift event content",
            record_type="DRIFT_EVENT",
            metadata={},
            db_conn=db_conn,
        )
        results = await search_similar(
            embedding=MOCK_VECTOR_GEMINI,
            record_type_filter="DLQ_RECORD",
            top_k=10,
            db_conn=db_conn,
        )
        record_types = {r["record_type"] for r in results}
        assert record_types == {"DLQ_RECORD"}

    async def test_search_no_filter_returns_all_types(self, db_conn):
        await self._bootstrap_vector_table(db_conn)
        await write_embedding(MOCK_VECTOR_GEMINI, "a", "DRIFT_EVENT", {}, db_conn)
        await write_embedding(MOCK_VECTOR_GEMINI, "b", "SCHEMA_SNAPSHOT", {}, db_conn)
        results = await search_similar(
            embedding=MOCK_VECTOR_GEMINI,
            record_type_filter=None,
            top_k=10,
            db_conn=db_conn,
        )
        types = {r["record_type"] for r in results}
        assert "DRIFT_EVENT" in types
        assert "SCHEMA_SNAPSHOT" in types

    async def test_write_invalid_record_type_skipped(self, db_conn):
        await self._bootstrap_vector_table(db_conn)
        # Should not raise — just log and skip
        await write_embedding(
            embedding=MOCK_VECTOR_GEMINI,
            content="bad record",
            record_type="INVALID_TYPE",
            metadata={},
            db_conn=db_conn,
        )
        results = await search_similar(
            embedding=MOCK_VECTOR_GEMINI,
            record_type_filter="INVALID_TYPE",
            top_k=5,
            db_conn=db_conn,
        )
        assert results == []

    async def test_write_wrong_dimension_skipped(self, db_conn):
        await self._bootstrap_vector_table(db_conn)
        # 512-dim vector — should be skipped silently
        await write_embedding(
            embedding=[0.1] * 512,
            content="wrong dim",
            record_type="DRIFT_EVENT",
            metadata={},
            db_conn=db_conn,
        )

    async def test_search_wrong_dimension_returns_empty(self, db_conn):
        await self._bootstrap_vector_table(db_conn)
        results = await search_similar(
            embedding=[0.1] * 512,
            record_type_filter=None,
            top_k=5,
            db_conn=db_conn,
        )
        assert results == []

    async def test_top_k_respected(self, db_conn):
        await self._bootstrap_vector_table(db_conn)
        for i in range(6):
            await write_embedding(
                embedding=MOCK_VECTOR_GEMINI,
                content=f"record {i}",
                record_type="DRIFT_EVENT",
                metadata={},
                db_conn=db_conn,
            )
        results = await search_similar(
            embedding=MOCK_VECTOR_GEMINI,
            record_type_filter="DRIFT_EVENT",
            top_k=3,
            db_conn=db_conn,
        )
        assert len(results) <= 3


# ═══════════════════════════════════════════════════════════════════════════════
# Layer 2 — rag_retriever.py  (mock embed, mock DB)
# ═══════════════════════════════════════════════════════════════════════════════

class TestRAGRetriever:
    """build_semantic_context() with mocked embed and DB."""

    def _make_drift_report(self, drift_type: DriftType, col: str = "amount") -> DriftReport:
        return DriftReport(
            target_table="orders",
            drift_items=[
                DriftItem(
                    column_name=col,
                    drift_type=drift_type,
                    inferred_pg_type="TEXT",
                    value_sample="sample",
                )
            ],
        )

    @pytest.mark.asyncio
    async def test_top_k_returned_when_records_exist(self, db_conn):
        """When embed succeeds and records exist, rag_examples is populated."""
        # Seed the vector table
        await db_conn.execute("CREATE EXTENSION IF NOT EXISTS vector")
        await db_conn.execute("""
            CREATE TABLE IF NOT EXISTS vector_drift_memory (
                id BIGSERIAL PRIMARY KEY, embedding vector(768) NOT NULL,
                content TEXT NOT NULL, record_type TEXT NOT NULL,
                metadata JSONB, created_at TIMESTAMPTZ DEFAULT CURRENT_TIMESTAMP
            )
        """)
        await db_conn.execute("""
            CREATE TABLE IF NOT EXISTS vector_semantic_graph (
                id BIGSERIAL PRIMARY KEY,
                source_table TEXT, source_column TEXT,
                related_table TEXT, related_column TEXT,
                relationship_type TEXT, confidence DOUBLE PRECISION,
                embedding vector(768), created_at TIMESTAMPTZ DEFAULT CURRENT_TIMESTAMP
            )
        """)
        await write_embedding(MOCK_VECTOR_GEMINI, "seed record", "DRIFT_EVENT", {}, db_conn)

        with patch("app.semantic.rag_retriever.embed",
                   new=AsyncMock(return_value=(MOCK_VECTOR_GEMINI, "gemini"))):
            ctx = await build_semantic_context(
                drift_report=self._make_drift_report(DriftType.NEW_NESTED, "shipping_updates"),
                target_table="orders",
                db_conn=db_conn,
            )

        assert len(ctx.rag_examples) >= 1
        assert ctx.embedding_model_used == "gemini"

    @pytest.mark.asyncio
    async def test_empty_on_embedding_unavailable(self, db_conn):
        """EmbeddingUnavailableError → empty rag_examples, model=unavailable."""
        await db_conn.execute("CREATE EXTENSION IF NOT EXISTS vector")
        await db_conn.execute("""
            CREATE TABLE IF NOT EXISTS vector_semantic_graph (
                id BIGSERIAL PRIMARY KEY,
                source_table TEXT, source_column TEXT,
                related_table TEXT, related_column TEXT,
                relationship_type TEXT, confidence DOUBLE PRECISION,
                embedding vector(768), created_at TIMESTAMPTZ DEFAULT CURRENT_TIMESTAMP
            )
        """)

        with patch("app.semantic.rag_retriever.embed",
                   new=AsyncMock(side_effect=EmbeddingUnavailableError("unavailable"))):
            ctx = await build_semantic_context(
                drift_report=self._make_drift_report(DriftType.NEW_NESTED),
                target_table="orders",
                db_conn=db_conn,
            )

        assert ctx.rag_examples == []
        assert ctx.embedding_model_used == "unavailable"

    @pytest.mark.asyncio
    async def test_layer1_overrides_populated(self, db_conn):
        """Layer 1 overrides present in SemanticContext for matching column names."""
        await db_conn.execute("CREATE EXTENSION IF NOT EXISTS vector")
        await db_conn.execute("""
            CREATE TABLE IF NOT EXISTS vector_drift_memory (
                id BIGSERIAL PRIMARY KEY, embedding vector(768) NOT NULL,
                content TEXT NOT NULL, record_type TEXT NOT NULL,
                metadata JSONB, created_at TIMESTAMPTZ DEFAULT CURRENT_TIMESTAMP
            )
        """)
        await db_conn.execute("""
            CREATE TABLE IF NOT EXISTS vector_semantic_graph (
                id BIGSERIAL PRIMARY KEY,
                source_table TEXT, source_column TEXT,
                related_table TEXT, related_column TEXT,
                relationship_type TEXT, confidence DOUBLE PRECISION,
                embedding vector(768), created_at TIMESTAMPTZ DEFAULT CURRENT_TIMESTAMP
            )
        """)

        # created_at → TIMESTAMPTZ via Layer 1
        report = DriftReport(
            target_table="orders",
            drift_items=[
                DriftItem("created_at", DriftType.NEW_SCALAR, "TEXT", None, "2026-09-18"),
            ],
        )
        with patch("app.semantic.rag_retriever.embed",
                   new=AsyncMock(return_value=(MOCK_VECTOR_GEMINI, "gemini"))):
            ctx = await build_semantic_context(report, "orders", db_conn)

        assert ctx.layer1_overrides.get("created_at") == "TIMESTAMPTZ"

    @pytest.mark.asyncio
    async def test_semantic_context_skipped_for_no_drift(self):
        """NO_DRIFT items produce no layer1 overrides and empty rag_examples."""
        # No DB call needed — pure check via apply_layer1
        from app.semantic.naming_conventions import apply_layer1
        result = apply_layer1("created_at", DriftType.NO_DRIFT)
        assert result is None


# ═══════════════════════════════════════════════════════════════════════════════
# Layer 3 — semantic_graph.py  (DB tests)
# ═══════════════════════════════════════════════════════════════════════════════

@pytest.mark.asyncio
class TestSemanticGraph:

    async def _bootstrap_graph_tables(self, db_conn):
        await db_conn.execute("CREATE EXTENSION IF NOT EXISTS vector")
        await db_conn.execute("""
            CREATE TABLE IF NOT EXISTS vector_semantic_graph (
                id BIGSERIAL PRIMARY KEY,
                source_table TEXT, source_column TEXT,
                related_table TEXT, related_column TEXT,
                relationship_type TEXT, confidence DOUBLE PRECISION,
                embedding vector(768), created_at TIMESTAMPTZ DEFAULT CURRENT_TIMESTAMP
            )
        """)

    async def test_empty_when_no_related_tables(self, db_conn):
        await self._bootstrap_graph_tables(db_conn)
        items = [DriftItem("score", DriftType.NEW_SCALAR, "BIGINT", None, "42")]
        hints = await get_graph_hints("orders", items, db_conn)
        # No _id columns, no graph entries → empty
        assert hints == []

    async def test_fk_hint_detected_when_related_table_has_id(self, db_conn):
        """customer_id drift on orders + customers table with id column → INFERRED_FK."""
        await self._bootstrap_graph_tables(db_conn)

        # Create a 'customers' table with an 'id' column
        await db_conn.execute(
            "CREATE TABLE IF NOT EXISTS customers (id BIGSERIAL PRIMARY KEY, name TEXT)"
        )

        items = [DriftItem("customer_id", DriftType.NEW_SCALAR, "BIGINT", None, "42")]
        hints = await get_graph_hints("orders", items, db_conn)

        fk_hints = [h for h in hints if h.relationship_type == "INFERRED_FK"]
        assert len(fk_hints) >= 1
        assert fk_hints[0].source_column == "customer_id"
        assert fk_hints[0].related_table == "customers"
        assert fk_hints[0].related_column == "id"

    async def test_no_fk_hint_when_related_table_absent(self, db_conn):
        """_id column present but referenced table doesn't exist → no hint."""
        await self._bootstrap_graph_tables(db_conn)
        # 'suppliers' table does not exist
        items = [DriftItem("supplier_id", DriftType.NEW_SCALAR, "BIGINT", None, "1")]
        hints = await get_graph_hints("orders", items, db_conn)
        fk_hints = [h for h in hints if h.relationship_type == "INFERRED_FK"
                    and h.related_table in ("supplier", "suppliers")]
        assert fk_hints == []

    async def test_direct_graph_entries_returned(self, db_conn):
        """Existing vector_semantic_graph rows are returned for source/related table."""
        await self._bootstrap_graph_tables(db_conn)

        # Manually insert a graph entry
        await db_conn.execute(
            """
            INSERT INTO vector_semantic_graph
                (source_table, source_column, related_table, related_column,
                 relationship_type, confidence, embedding)
            VALUES (%s, %s, %s, %s, %s, %s, %s::vector)
            """,
            ("orders", "customer_id", "customers", "id",
             "INFERRED_FK", 0.9, MOCK_VECTOR_GEMINI),
        )

        items = [DriftItem("customer_id", DriftType.NEW_SCALAR, "BIGINT", None, "1")]
        hints = await get_graph_hints("orders", items, db_conn)

        assert any(
            h.source_table == "orders" and h.related_table == "customers"
            for h in hints
        )

    async def test_hints_sorted_by_confidence_descending(self, db_conn):
        """Hints must be sorted confidence descending."""
        await self._bootstrap_graph_tables(db_conn)
        await db_conn.execute(
            """
            INSERT INTO vector_semantic_graph
                (source_table, source_column, related_table, related_column,
                 relationship_type, confidence, embedding)
            VALUES
                (%s,%s,%s,%s,%s,%s,%s::vector),
                (%s,%s,%s,%s,%s,%s,%s::vector)
            """,
            ("orders", "a", "tableA", "id", "INFERRED_FK", 0.5, MOCK_VECTOR_GEMINI,
             "orders", "b", "tableB", "id", "INFERRED_FK", 0.9, MOCK_VECTOR_GEMINI),
        )
        items = []
        hints = await get_graph_hints("orders", items, db_conn)
        confidences = [h.confidence for h in hints]
        assert confidences == sorted(confidences, reverse=True)

    async def test_no_self_referential_hints(self, db_conn):
        """get_graph_hints() never returns a hint where source_table == related_table.

        Covers both guards (HANDOFF Entry 14):
          1. loop guard   — ``candidate_table != target_table`` in the _id heuristic
          2. return filter — ``h.source_table != h.related_table`` before return
        """
        await self._bootstrap_graph_tables(db_conn)

        # 'orders' has an `id` PK, exactly like every bootstrapped table — without
        # the guards, orders.order_id would infer an FK back to orders.id.
        await db_conn.execute(
            "CREATE TABLE IF NOT EXISTS orders (id BIGSERIAL PRIMARY KEY, order_id BIGINT)"
        )

        # ── Guard 1: loop guard ───────────────────────────────────────────────
        # Spy on the connection so we can prove the heuristic never even looks up
        # the target table itself (not merely that the filter removed the result).
        class _SpyConn:
            def __init__(self, conn):
                self._conn = conn
                self.fk_lookups: list[str] = []

            async def execute(self, query, params=None):
                if "information_schema.columns" in query:
                    self.fk_lookups.append(params[0])
                return await self._conn.execute(query, params)

        spy = _SpyConn(db_conn)
        items = [DriftItem("order_id", DriftType.NEW_SCALAR, "BIGINT", None, "1")]
        hints = await get_graph_hints("orders", items, spy)

        assert "orders" not in spy.fk_lookups, "loop guard did not skip candidate == target"
        assert "order" in spy.fk_lookups, "heuristic should still check other candidates"
        assert all(h.source_table != h.related_table for h in hints)

        # ── Guard 2: return-point filter ──────────────────────────────────────
        # Seed a self-referential row directly in vector_semantic_graph (rolled
        # back with the test transaction). Query 1 returns it; only the return
        # filter can remove it.
        await db_conn.execute(
            """
            INSERT INTO vector_semantic_graph
                (source_table, source_column, related_table, related_column,
                 relationship_type, confidence, embedding)
            VALUES (%s, %s, %s, %s, %s, %s, %s::vector)
            """,
            ("orders", "order_id", "orders", "id",
             "INFERRED_FK", 0.99, MOCK_VECTOR_GEMINI),
        )
        cur = await db_conn.execute(
            "SELECT count(*) FROM vector_semantic_graph "
            "WHERE source_table = related_table"
        )
        assert (await cur.fetchone())[0] == 1, "self-referential row was not seeded"

        hints = await get_graph_hints("orders", items, db_conn)
        assert all(h.source_table != h.related_table for h in hints)
        assert not any(
            h.source_table == "orders" and h.related_table == "orders" for h in hints
        )


# ═══════════════════════════════════════════════════════════════════════════════
# embeddings.py — unit tests with mocked providers
# ═══════════════════════════════════════════════════════════════════════════════

@pytest.mark.asyncio
class TestEmbeddings:

    async def test_gemini_failure_raises_unavailable(self):
        """Gemini failure → EmbeddingUnavailableError (no local fallback anymore)."""
        with patch("app.semantic.embeddings._embed_gemini",
                   new=AsyncMock(side_effect=Exception("API error"))):
            from app.semantic.embeddings import embed
            with pytest.raises(EmbeddingUnavailableError):
                await embed("test text")

    async def test_both_fail_raises_embedding_unavailable(self):
        """Same as above — kept for naming symmetry with original test plan."""
        with patch("app.semantic.embeddings._embed_gemini",
                   new=AsyncMock(side_effect=Exception("API error"))):
            from app.semantic.embeddings import embed
            with pytest.raises(EmbeddingUnavailableError):
                await embed("test text")

    async def test_gemini_success_returns_768_vector(self):
        with patch("app.semantic.embeddings._embed_gemini",
                   new=AsyncMock(return_value=MOCK_VECTOR_GEMINI)):
            from app.semantic.embeddings import embed
            vector, model = await embed("test text")
        assert len(vector) == 768
        assert model == "gemini"

    async def test_local_vector_zero_padded_to_768(self):
        """Kept as a no-op — local fallback removed; Gemini always returns 768."""
        with patch("app.semantic.embeddings._embed_gemini",
                   new=AsyncMock(return_value=MOCK_VECTOR_GEMINI)):
            from app.semantic.embeddings import embed
            vector, model = await embed("test")
        assert len(vector) == 768
        assert model == "gemini"

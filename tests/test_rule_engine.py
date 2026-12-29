"""
tests/test_rule_engine.py
──────────────────────────
Tests for app/agent/rule_engine.py.

Coverage targets (docs/architecture/guide.md § Testing Expectations):
  ✓ All 8 rule-based DDL mappings:
      1. NEW_SCALAR → TEXT (raw inference)
      2. NEW_SCALAR → BIGINT (raw inference)
      3. NEW_SCALAR → DOUBLE PRECISION (raw inference)
      4. NEW_SCALAR → BOOLEAN (raw inference)
      5. NEW_SCALAR → TIMESTAMPTZ (Layer 1 override _at)
      6. NEW_SCALAR → NUMERIC(18,4) (Layer 1 override _amount)
      7. NEW_SCALAR → JSONB (Layer 1 override _payload)
      8. TYPE_WIDENING → ALTER COLUMN TYPE
  ✓ Layer 1 override takes precedence over raw inferred type
  ✓ NO_DRIFT returns None
  ✓ NEW_NESTED returns None (LLM path)
  ✓ TYPE_CONFLICT returns None (LLM path)
  ✓ DDLProposal fields correct (llm_generated=False, requires_human_review=False)
  ✓ DDL statement format correct (no semicolon, correct SQL keywords)
  ✓ drift_type_label correct per mapping

Pure logic tests — no DB, no LLM.
"""

import pytest

from app.agent.rule_engine import (
    DDLProposal,
    generate_rule_based_ddl,
    generate_add_column_ddl,
    generate_alter_column_ddl,
)
from app.inspector.drift import DriftItem, DriftType


# ── Helpers ───────────────────────────────────────────────────────────────────

def _scalar_item(col: str, pg_type: str, sample: str = "val") -> DriftItem:
    return DriftItem(
        column_name=col,
        drift_type=DriftType.NEW_SCALAR,
        inferred_pg_type=pg_type,
        existing_pg_type=None,
        value_sample=sample,
    )

def _widening_item(col: str, inferred: str, existing: str) -> DriftItem:
    return DriftItem(
        column_name=col,
        drift_type=DriftType.TYPE_WIDENING,
        inferred_pg_type=inferred,
        existing_pg_type=existing,
        value_sample="val",
    )

def _nested_item(col: str) -> DriftItem:
    return DriftItem(
        column_name=col,
        drift_type=DriftType.NEW_NESTED,
        inferred_pg_type="JSONB",
        existing_pg_type=None,
        value_sample='{"key":"val"}',
    )

def _conflict_item(col: str) -> DriftItem:
    return DriftItem(
        column_name=col,
        drift_type=DriftType.TYPE_CONFLICT,
        inferred_pg_type="TEXT",
        existing_pg_type="bigint",
        value_sample="pending",
    )

def _no_drift_item(col: str) -> DriftItem:
    return DriftItem(
        column_name=col,
        drift_type=DriftType.NO_DRIFT,
        inferred_pg_type="TEXT",
        existing_pg_type="text",
        value_sample="val",
    )


# ═══════════════════════════════════════════════════════════════════════════════
# Mapping 1 — NEW_SCALAR → TEXT
# ═══════════════════════════════════════════════════════════════════════════════

class TestMapping1TextScalar:

    def test_raw_text_inference(self):
        item = _scalar_item("description", "TEXT")
        proposal = generate_rule_based_ddl("orders", item, {})
        assert proposal is not None
        assert "ADD COLUMN description TEXT" in proposal.ddl_statement

    def test_no_trailing_semicolon(self):
        item = _scalar_item("notes", "TEXT")
        proposal = generate_rule_based_ddl("orders", item, {})
        assert not proposal.ddl_statement.rstrip().endswith(";")

    def test_drift_type_label_additive_scalar(self):
        item = _scalar_item("label", "TEXT")
        proposal = generate_rule_based_ddl("orders", item, {})
        assert proposal.drift_type_label == "ADDITIVE_SCALAR"

    def test_not_llm_generated(self):
        item = _scalar_item("label", "TEXT")
        proposal = generate_rule_based_ddl("orders", item, {})
        assert proposal.llm_generated is False
        assert proposal.requires_human_review is False

    def test_layer1_text_override_code(self):
        """_code Layer 1 override → TEXT via override map."""
        item = _scalar_item("promo_code", "TEXT")
        proposal = generate_rule_based_ddl("orders", item, {"promo_code": "TEXT"})
        assert "ADD COLUMN promo_code TEXT" in proposal.ddl_statement

    def test_layer1_text_override_email(self):
        item = _scalar_item("user_email", "TEXT")
        proposal = generate_rule_based_ddl("orders", item, {"user_email": "TEXT"})
        assert "ADD COLUMN user_email TEXT" in proposal.ddl_statement


# ═══════════════════════════════════════════════════════════════════════════════
# Mapping 2 — NEW_SCALAR → BIGINT
# ═══════════════════════════════════════════════════════════════════════════════

class TestMapping2BigintScalar:

    def test_raw_bigint_inference(self):
        item = _scalar_item("quantity", "BIGINT")
        proposal = generate_rule_based_ddl("orders", item, {})
        assert "ADD COLUMN quantity BIGINT" in proposal.ddl_statement

    def test_layer1_id_override(self):
        """_id Layer 1 override → BIGINT even if raw type was TEXT."""
        item = _scalar_item("customer_id", "TEXT")
        proposal = generate_rule_based_ddl("orders", item, {"customer_id": "BIGINT"})
        assert "ADD COLUMN customer_id BIGINT" in proposal.ddl_statement

    def test_layer1_count_override(self):
        item = _scalar_item("item_count", "TEXT")
        proposal = generate_rule_based_ddl("orders", item, {"item_count": "BIGINT"})
        assert "ADD COLUMN item_count BIGINT" in proposal.ddl_statement

    def test_drift_type_label(self):
        item = _scalar_item("order_id", "BIGINT")
        proposal = generate_rule_based_ddl("orders", item, {})
        assert proposal.drift_type_label == "ADDITIVE_SCALAR"


# ═══════════════════════════════════════════════════════════════════════════════
# Mapping 3 — NEW_SCALAR → DOUBLE PRECISION
# ═══════════════════════════════════════════════════════════════════════════════

class TestMapping3DoublePrecision:

    def test_raw_double_precision(self):
        item = _scalar_item("score", "DOUBLE PRECISION")
        proposal = generate_rule_based_ddl("metrics", item, {})
        assert "ADD COLUMN score DOUBLE PRECISION" in proposal.ddl_statement

    def test_not_llm_generated(self):
        item = _scalar_item("ratio", "DOUBLE PRECISION")
        proposal = generate_rule_based_ddl("metrics", item, {})
        assert proposal.llm_generated is False

    def test_column_name_preserved(self):
        item = _scalar_item("conversion_rate", "DOUBLE PRECISION")
        proposal = generate_rule_based_ddl("metrics", item, {})
        assert proposal.column_name == "conversion_rate"
        assert proposal.target_table == "metrics"


# ═══════════════════════════════════════════════════════════════════════════════
# Mapping 4 — NEW_SCALAR → BOOLEAN
# ═══════════════════════════════════════════════════════════════════════════════

class TestMapping4Boolean:

    def test_raw_boolean(self):
        item = _scalar_item("active", "BOOLEAN")
        proposal = generate_rule_based_ddl("users", item, {})
        assert "ADD COLUMN active BOOLEAN" in proposal.ddl_statement

    def test_layer1_is_prefix_override(self):
        """is_ Layer 1 override → BOOLEAN."""
        item = _scalar_item("is_active", "TEXT")
        proposal = generate_rule_based_ddl("users", item, {"is_active": "BOOLEAN"})
        assert "ADD COLUMN is_active BOOLEAN" in proposal.ddl_statement

    def test_layer1_has_prefix_override(self):
        item = _scalar_item("has_discount", "TEXT")
        proposal = generate_rule_based_ddl("orders", item, {"has_discount": "BOOLEAN"})
        assert "ADD COLUMN has_discount BOOLEAN" in proposal.ddl_statement


# ═══════════════════════════════════════════════════════════════════════════════
# Mapping 5 — NEW_SCALAR → TIMESTAMPTZ (Layer 1 _at override)
# ═══════════════════════════════════════════════════════════════════════════════

class TestMapping5Timestamptz:

    def test_layer1_at_override(self):
        item = _scalar_item("shipped_at", "TEXT")
        proposal = generate_rule_based_ddl("orders", item, {"shipped_at": "TIMESTAMPTZ"})
        assert "ADD COLUMN shipped_at TIMESTAMPTZ" in proposal.ddl_statement

    def test_layer1_timestamp_suffix(self):
        item = _scalar_item("event_timestamp", "TEXT")
        proposal = generate_rule_based_ddl("events", item, {"event_timestamp": "TIMESTAMPTZ"})
        assert "ADD COLUMN event_timestamp TIMESTAMPTZ" in proposal.ddl_statement

    def test_drift_type_label(self):
        item = _scalar_item("created_at", "TEXT")
        proposal = generate_rule_based_ddl("orders", item, {"created_at": "TIMESTAMPTZ"})
        assert proposal.drift_type_label == "ADDITIVE_SCALAR"


# ═══════════════════════════════════════════════════════════════════════════════
# Mapping 6 — NEW_SCALAR → NUMERIC(18,4) (Layer 1 _amount override)
# ═══════════════════════════════════════════════════════════════════════════════

class TestMapping6Numeric:

    def test_layer1_amount_override(self):
        item = _scalar_item("payment_amount", "DOUBLE PRECISION")
        proposal = generate_rule_based_ddl("orders", item, {"payment_amount": "NUMERIC(18,4)"})
        assert "ADD COLUMN payment_amount NUMERIC(18,4)" in proposal.ddl_statement

    def test_layer1_price_override(self):
        item = _scalar_item("unit_price", "DOUBLE PRECISION")
        proposal = generate_rule_based_ddl("products", item, {"unit_price": "NUMERIC(18,4)"})
        assert "ADD COLUMN unit_price NUMERIC(18,4)" in proposal.ddl_statement

    def test_layer1_fee_override(self):
        item = _scalar_item("late_fee", "DOUBLE PRECISION")
        proposal = generate_rule_based_ddl("invoices", item, {"late_fee": "NUMERIC(18,4)"})
        assert "ADD COLUMN late_fee NUMERIC(18,4)" in proposal.ddl_statement


# ═══════════════════════════════════════════════════════════════════════════════
# Mapping 7 — NEW_SCALAR → JSONB (Layer 1 _payload / _data override)
# ═══════════════════════════════════════════════════════════════════════════════

class TestMapping7JsonbOverride:

    def test_layer1_payload_override(self):
        item = _scalar_item("event_payload", "TEXT")
        proposal = generate_rule_based_ddl("events", item, {"event_payload": "JSONB"})
        assert "ADD COLUMN event_payload JSONB" in proposal.ddl_statement

    def test_layer1_data_override(self):
        item = _scalar_item("request_data", "TEXT")
        proposal = generate_rule_based_ddl("logs", item, {"request_data": "JSONB"})
        assert "ADD COLUMN request_data JSONB" in proposal.ddl_statement

    def test_drift_type_label_jsonb_fallback(self):
        item = _scalar_item("meta_data", "TEXT")
        proposal = generate_rule_based_ddl("events", item, {"meta_data": "JSONB"})
        assert proposal.drift_type_label == "JSONB_FALLBACK"


# ═══════════════════════════════════════════════════════════════════════════════
# Mapping 8 — TYPE_WIDENING → ALTER COLUMN TYPE
# ═══════════════════════════════════════════════════════════════════════════════

class TestMapping8TypeWidening:

    def test_integer_to_bigint(self):
        item = _widening_item("order_id", "BIGINT", "integer")
        proposal = generate_rule_based_ddl("orders", item, {})
        assert "ALTER COLUMN order_id TYPE BIGINT" in proposal.ddl_statement

    def test_varchar_to_text(self):
        item = _widening_item("label", "TEXT", "character varying")
        proposal = generate_rule_based_ddl("products", item, {})
        assert "ALTER COLUMN label TYPE TEXT" in proposal.ddl_statement

    def test_real_to_double(self):
        item = _widening_item("ratio", "DOUBLE PRECISION", "real")
        proposal = generate_rule_based_ddl("metrics", item, {})
        assert "ALTER COLUMN ratio TYPE DOUBLE PRECISION" in proposal.ddl_statement

    def test_smallint_to_bigint(self):
        item = _widening_item("count", "BIGINT", "smallint")
        proposal = generate_rule_based_ddl("stats", item, {})
        assert "ALTER COLUMN count TYPE BIGINT" in proposal.ddl_statement

    def test_drift_type_label(self):
        item = _widening_item("score", "BIGINT", "integer")
        proposal = generate_rule_based_ddl("users", item, {})
        assert proposal.drift_type_label == "TYPE_WIDENING"

    def test_not_llm_generated(self):
        item = _widening_item("score", "BIGINT", "integer")
        proposal = generate_rule_based_ddl("users", item, {})
        assert proposal.llm_generated is False
        assert proposal.requires_human_review is False

    def test_no_trailing_semicolon(self):
        item = _widening_item("score", "BIGINT", "integer")
        proposal = generate_rule_based_ddl("users", item, {})
        assert not proposal.ddl_statement.rstrip().endswith(";")

    def test_alter_table_keyword_present(self):
        item = _widening_item("score", "BIGINT", "integer")
        proposal = generate_rule_based_ddl("users", item, {})
        assert proposal.ddl_statement.upper().startswith("ALTER TABLE")


# ═══════════════════════════════════════════════════════════════════════════════
# LLM-required cases — generate_rule_based_ddl returns None
# ═══════════════════════════════════════════════════════════════════════════════

class TestLLMRequiredCases:

    def test_no_drift_returns_none(self):
        item = _no_drift_item("name")
        assert generate_rule_based_ddl("users", item, {}) is None

    def test_new_nested_returns_none(self):
        item = _nested_item("shipping_updates")
        assert generate_rule_based_ddl("orders", item, {}) is None

    def test_type_conflict_returns_none(self):
        item = _conflict_item("amount")
        assert generate_rule_based_ddl("orders", item, {}) is None


# ═══════════════════════════════════════════════════════════════════════════════
# Layer 1 override precedence
# ═══════════════════════════════════════════════════════════════════════════════

class TestLayer1Precedence:

    def test_override_beats_raw_inference(self):
        """If raw inference is DOUBLE PRECISION but Layer 1 says NUMERIC(18,4), use NUMERIC."""
        item = _scalar_item("unit_price", "DOUBLE PRECISION")
        proposal = generate_rule_based_ddl("products", item, {"unit_price": "NUMERIC(18,4)"})
        assert "NUMERIC(18,4)" in proposal.ddl_statement
        assert "DOUBLE PRECISION" not in proposal.ddl_statement

    def test_no_override_uses_raw_inference(self):
        """Without override, raw inferred type is used."""
        item = _scalar_item("score", "DOUBLE PRECISION")
        proposal = generate_rule_based_ddl("metrics", item, {})
        assert "DOUBLE PRECISION" in proposal.ddl_statement

    def test_empty_overrides_dict_uses_raw(self):
        item = _scalar_item("tag", "TEXT")
        proposal = generate_rule_based_ddl("items", item, {})
        assert "TEXT" in proposal.ddl_statement

    def test_override_for_different_column_not_applied(self):
        """Override for column X must not affect column Y."""
        item = _scalar_item("description", "TEXT")
        proposal = generate_rule_based_ddl("items", item, {"other_col": "BIGINT"})
        assert "TEXT" in proposal.ddl_statement


# ═══════════════════════════════════════════════════════════════════════════════
# DDLProposal field correctness
# ═══════════════════════════════════════════════════════════════════════════════

class TestDDLProposalFields:

    def test_column_name_set(self):
        item = _scalar_item("email", "TEXT")
        proposal = generate_rule_based_ddl("users", item, {})
        assert proposal.column_name == "email"

    def test_target_table_set(self):
        item = _scalar_item("email", "TEXT")
        proposal = generate_rule_based_ddl("users", item, {})
        assert proposal.target_table == "users"

    def test_rag_context_used_empty_for_rule_based(self):
        item = _scalar_item("email", "TEXT")
        proposal = generate_rule_based_ddl("users", item, {})
        assert proposal.rag_context_used == []

    def test_type_conflict_requires_human_review_false_for_rule_based(self):
        """Rule-based proposals never require human review."""
        item = _scalar_item("score", "BIGINT")
        proposal = generate_rule_based_ddl("metrics", item, {})
        assert proposal.requires_human_review is False

    def test_widening_requires_human_review_false(self):
        item = _widening_item("count", "BIGINT", "integer")
        proposal = generate_rule_based_ddl("stats", item, {})
        assert proposal.requires_human_review is False

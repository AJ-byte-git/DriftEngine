"""
app/agent/rule_engine.py
─────────────────────────
Rule-based DDL generation — no LLM, no imports from llm_agent.py.

Rules (docs/architecture/guide.md § DDLAgent Node):
- Handles NEW_SCALAR and TYPE_WIDENING drift items only.
- NEW_NESTED and TYPE_CONFLICT are routed to llm_agent.py (never here).
- Layer 1 type overrides from SemanticContext take precedence over raw inference.
- One DDLProposal per DriftItem — never batch multiple columns into one statement.
- Never generate DROP, TRUNCATE, DELETE, or type-narrowing DDL.

8 rule-based mappings:
  1. NEW_SCALAR → TEXT (raw or Layer 1 _code, _key, _token, _hash, _url, _email, etc.)
  2. NEW_SCALAR → BIGINT (raw or Layer 1 _id, _count, _total)
  3. NEW_SCALAR → DOUBLE PRECISION (raw inference)
  4. NEW_SCALAR → BOOLEAN (raw or Layer 1 is_, has_)
  5. NEW_SCALAR → TIMESTAMPTZ (Layer 1 _at, _time override)
  6. NEW_SCALAR → NUMERIC(18,4) (Layer 1 _amount, _price override)
  7. NEW_SCALAR → JSONB (Layer 1 _json, _data, _payload override)
  8. TYPE_WIDENING → ALTER COLUMN TYPE {new_type}
"""

from __future__ import annotations

import logging
from dataclasses import dataclass, field

from app.inspector.drift import DriftItem, DriftType

logger = logging.getLogger(__name__)

# ── Output dataclass ──────────────────────────────────────────────────────────

@dataclass
class DDLProposal:
    """A single DDL statement proposal for one DriftItem."""
    ddl_statement: str
    drift_type_label: str        # stored in schema_migration_log.drift_type
    llm_generated: bool
    requires_human_review: bool
    rag_context_used: list[dict] = field(default_factory=list)

    # The original DriftItem this proposal addresses (for traceability).
    column_name: str = ""
    target_table: str = ""


# ── Type resolution helpers ───────────────────────────────────────────────────

def _resolve_type(
    item: DriftItem,
    layer1_overrides: dict[str, str],
) -> str:
    """Return the effective PostgreSQL type for *item*.

    Layer 1 override takes precedence over the raw inferred type.
    """
    return layer1_overrides.get(item.column_name) or item.inferred_pg_type or "TEXT"


# ── Rule table for NEW_SCALAR ─────────────────────────────────────────────────
# Maps resolved PG type → drift_type_label for schema_migration_log.
_SCALAR_TYPE_LABELS: dict[str, str] = {
    "TEXT":             "ADDITIVE_SCALAR",
    "BIGINT":           "ADDITIVE_SCALAR",
    "DOUBLE PRECISION": "ADDITIVE_SCALAR",
    "BOOLEAN":          "ADDITIVE_SCALAR",
    "TIMESTAMPTZ":      "ADDITIVE_SCALAR",
    "NUMERIC(18,4)":    "ADDITIVE_SCALAR",
    "JSONB":            "JSONB_FALLBACK",
}


def generate_add_column_ddl(
    table_name: str,
    item: DriftItem,
    layer1_overrides: dict[str, str],
) -> DDLProposal:
    """Generate an ADD COLUMN DDL proposal for a NEW_SCALAR drift item.

    Args:
        table_name:       Target table name.
        item:             DriftItem with drift_type == NEW_SCALAR.
        layer1_overrides: Layer 1 type overrides from SemanticContext.

    Returns:
        DDLProposal with rule-based DDL.
    """
    pg_type = _resolve_type(item, layer1_overrides)
    ddl = f"ALTER TABLE {table_name} ADD COLUMN {item.column_name} {pg_type}"
    label = _SCALAR_TYPE_LABELS.get(pg_type, "ADDITIVE_SCALAR")

    logger.debug(
        "generate_add_column_ddl: %s.%s → %s (label=%s)",
        table_name, item.column_name, pg_type, label,
    )
    return DDLProposal(
        ddl_statement=ddl,
        drift_type_label=label,
        llm_generated=False,
        requires_human_review=False,
        column_name=item.column_name,
        target_table=table_name,
    )


def generate_alter_column_ddl(
    table_name: str,
    item: DriftItem,
    layer1_overrides: dict[str, str],
) -> DDLProposal:
    """Generate an ALTER COLUMN TYPE DDL proposal for a TYPE_WIDENING drift item.

    Args:
        table_name:       Target table name.
        item:             DriftItem with drift_type == TYPE_WIDENING.
        layer1_overrides: Layer 1 type overrides (not typically applied to widening).

    Returns:
        DDLProposal with rule-based DDL.
    """
    new_type = _resolve_type(item, layer1_overrides)
    ddl = f"ALTER TABLE {table_name} ALTER COLUMN {item.column_name} TYPE {new_type}"

    logger.debug(
        "generate_alter_column_ddl: %s.%s → %s",
        table_name, item.column_name, new_type,
    )
    return DDLProposal(
        ddl_statement=ddl,
        drift_type_label="TYPE_WIDENING",
        llm_generated=False,
        requires_human_review=False,
        column_name=item.column_name,
        target_table=table_name,
    )


# ── Public interface ──────────────────────────────────────────────────────────

def generate_rule_based_ddl(
    table_name: str,
    item: DriftItem,
    layer1_overrides: dict[str, str],
) -> DDLProposal | None:
    """Generate a rule-based DDLProposal for *item*, or None if LLM is required.

    Returns None for NEW_NESTED and TYPE_CONFLICT — those must be routed to
    llm_agent.py by the DDLAgent node.

    Args:
        table_name:       Target PostgreSQL table name.
        item:             Single DriftItem to generate DDL for.
        layer1_overrides: Layer 1 type overrides from SemanticContext (may be empty).

    Returns:
        DDLProposal for rule-based cases, or None for LLM-required cases.
    """
    if item.drift_type == DriftType.NEW_SCALAR:
        return generate_add_column_ddl(table_name, item, layer1_overrides)

    if item.drift_type == DriftType.TYPE_WIDENING:
        return generate_alter_column_ddl(table_name, item, layer1_overrides)

    if item.drift_type == DriftType.NO_DRIFT:
        # No DDL needed — caller should skip.
        return None

    # NEW_NESTED and TYPE_CONFLICT require LLM.
    logger.debug(
        "generate_rule_based_ddl: %s requires LLM (drift_type=%s)",
        item.column_name, item.drift_type.value,
    )
    return None

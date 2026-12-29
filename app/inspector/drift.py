"""
app/inspector/drift.py
───────────────────────
DriftType enum, DriftItem / DriftReport dataclasses, Python→PostgreSQL type
inference, and the safe type-widening matrix.

Rules (docs/architecture/guide.md § InspectorAgent Node):
- bool must be checked BEFORE int (bool is a subclass of int in Python).
- None values → skip, produce no DriftItem.
- A value the existing column holds exactly is not drift (column_fit.py), whatever its
  JSON type.  Only if it does not fit: TYPE_WIDENING when the matrix has a wider type
  that does hold it, else TYPE_CONFLICT.
- No I/O — pure logic only. DB access is in catalog.py.
"""

from __future__ import annotations

import logging
import re
from dataclasses import dataclass, field, replace
from enum import Enum

from app.inspector.catalog import ColumnDefinition
from app.inspector.column_fit import INTEGER_RANGES, column_holds, parse_timestamp

logger = logging.getLogger(__name__)


# ── DriftType ─────────────────────────────────────────────────────────────────

class DriftType(str, Enum):
    """Classification of the schema drift detected for a single payload key."""

    NO_DRIFT      = "NO_DRIFT"       # Column exists and holds the value exactly
    NEW_SCALAR    = "NEW_SCALAR"     # Column absent, value is a scalar
    NEW_NESTED    = "NEW_NESTED"     # Column absent, value is dict or list
    TYPE_WIDENING = "TYPE_WIDENING"  # Column exists, a safe widening holds the value
    TYPE_CONFLICT = "TYPE_CONFLICT"  # Column exists, the value does not fit


# ── Dataclasses ───────────────────────────────────────────────────────────────

@dataclass
class DriftItem:
    """Drift analysis for a single payload key."""

    column_name: str
    drift_type: DriftType

    # PostgreSQL type inferred from the incoming value.
    # None only when drift_type is NO_DRIFT and no inference is needed.
    inferred_pg_type: str | None = None

    # Current column type from information_schema (None for new columns).
    existing_pg_type: str | None = None

    # A short representation of the incoming value — used in LLM prompts.
    # Truncated to 200 characters.
    value_sample: str | None = None


@dataclass
class DriftReport:
    """Aggregated drift analysis for one payload against one table."""

    target_table: str
    drift_items: list[DriftItem] = field(default_factory=list)

    # Conflicting columns whose proposed change a reviewer rejected (set by ddl_node).
    rejected: list[str] = field(default_factory=list)

    @property
    def has_drift(self) -> bool:
        return any(i.drift_type != DriftType.NO_DRIFT for i in self.drift_items)

    @property
    def needs_semantic(self) -> bool:
        """True when SemanticAnalysisAgent must run before DDL generation."""
        return any(
            i.drift_type in (DriftType.NEW_NESTED, DriftType.TYPE_CONFLICT)
            for i in self.drift_items
        )

    @property
    def conflicts(self) -> list[DriftItem]:
        """The items whose value does not fit its column."""
        return [i for i in self.drift_items if i.drift_type == DriftType.TYPE_CONFLICT]

    def conflict_reason(self, outcome: str) -> str:
        """The terminal_reason of a payload dead-lettered as TYPE_CONFLICT (no values).

        *outcome* is about the columns that were not rejected; it is left out if all were.
        """
        columns = ", ".join(
            f"{i.column_name} is {i.existing_pg_type}, got {i.inferred_pg_type}"
            for i in self.conflicts
        )
        if self.rejected:
            said = f"A proposed change to {', '.join(self.rejected)} was rejected"
            all_rejected = len(self.rejected) == len(self.conflicts)
            outcome = said if all_rejected else f"{said}. {outcome}"
        return f"TYPE_CONFLICT: {columns}. {outcome}; nothing was executed."


# ── Type inference ────────────────────────────────────────────────────────────

# ISO 8601 timestamp with a zone: "2026-09-22T14:00:00Z", "2026-09-22T14:00:00+05:30".
_ISO8601_PATTERN = re.compile(
    r'\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(\.\d+)?(Z|[+-]\d{2}:\d{2})'
)


def infer_pg_type(value: object) -> str | None:
    """Map a Python value to its PostgreSQL type string.

    Returns None when value is None — callers must skip None values entirely
    (produce no DriftItem).

    Order:
      1. None   → None (skip)
      2. bool   → BOOLEAN  (must precede int — bool is a subclass of int)
      3. int    → BIGINT, or NUMERIC outside its range
      4. float  → DOUBLE PRECISION
      5. str    → TIMESTAMPTZ if an ISO 8601 timestamp that type can hold, else TEXT
      6. dict   → JSONB
      7. list   → JSONB
    """
    if value is None:
        return None
    if isinstance(value, bool):
        return "BOOLEAN"
    if isinstance(value, int):
        low, high = INTEGER_RANGES["bigint"]
        return "BIGINT" if low <= value <= high else "NUMERIC"
    if isinstance(value, float):
        return "DOUBLE PRECISION"
    if isinstance(value, str):
        # fullmatch: ``$`` would also accept a trailing newline.
        if _ISO8601_PATTERN.fullmatch(value) and parse_timestamp(value):
            return "TIMESTAMPTZ"
        return "TEXT"
    if isinstance(value, dict):
        return "JSONB"
    if isinstance(value, list):
        return "JSONB"
    logger.warning("infer_pg_type: unrecognised Python type %s — defaulting to TEXT", type(value))
    return "TEXT"


# ── Safe widening matrix ──────────────────────────────────────────────────────

# (existing type, incoming inferred type) → the wider type to change the column to.
# Consulted only for a value the column does not hold, and used only if the wider type
# holds it.  A pair that is not listed is a TYPE_CONFLICT.
_SAFE_WIDENINGS: dict[tuple[str, str], str] = {
    ("integer",           "BIGINT"):           "BIGINT",
    ("smallint",          "BIGINT"):           "BIGINT",
    ("character varying", "TEXT"):             "TEXT",
    ("real",              "DOUBLE PRECISION"): "DOUBLE PRECISION",
    ("real",              "BIGINT"):           "DOUBLE PRECISION",
    # A number too long for numeric(p,s): plain numeric has no such limit.
    ("numeric",           "DOUBLE PRECISION"): "numeric",
    ("numeric",           "BIGINT"):           "numeric",
    ("numeric",           "NUMERIC"):          "numeric",
}


def classify_drift(
    column_name: str,
    value: object,
    existing_col: ColumnDefinition | None,
) -> DriftItem | None:
    """Produce a DriftItem for one payload key/value pair.

    Args:
        column_name:  The payload key.
        value:        The payload value.
        existing_col: The live column definition, or None if column is new.

    Returns:
        DriftItem, or None if value is None (skip).
    """
    inferred = infer_pg_type(value)

    # None values are explicitly skipped — no DriftItem produced.
    if inferred is None:
        logger.debug("classify_drift: skipping None value for column %r", column_name)
        return None

    sample = repr(value)[:200]

    # ── New column ────────────────────────────────────────────────────────────
    if existing_col is None:
        drift_type = DriftType.NEW_NESTED if inferred == "JSONB" else DriftType.NEW_SCALAR
        return DriftItem(
            column_name=column_name,
            drift_type=drift_type,
            inferred_pg_type=inferred,
            existing_pg_type=None,
            value_sample=sample,
        )

    # ── Existing column ───────────────────────────────────────────────────────
    existing_type = existing_col.data_type.strip().lower()
    if isinstance(value, str) and existing_type == "character varying":
        inferred = "TEXT"           # a timestamp is only a string to this column

    drift_type = DriftType.TYPE_CONFLICT
    if column_holds(existing_col, value):
        drift_type = DriftType.NO_DRIFT
    elif wider := _SAFE_WIDENINGS.get((existing_type, inferred)):
        widened_col = replace(
            existing_col, data_type=wider, character_maximum_length=None,
            numeric_precision=None, numeric_scale=None,
        )
        if column_holds(widened_col, value):
            drift_type, inferred = DriftType.TYPE_WIDENING, wider

    return DriftItem(
        column_name=column_name,
        drift_type=drift_type,
        inferred_pg_type=inferred,
        existing_pg_type=existing_col.data_type,
        value_sample=sample,
    )


# ── DriftReport builder ───────────────────────────────────────────────────────

def build_drift_report(
    target_table: str,
    payload: dict,
    existing_columns: list[ColumnDefinition],
) -> DriftReport:
    """Produce a DriftReport by comparing every payload key against the live schema.

    Args:
        target_table:     Name of the destination PostgreSQL table.
        payload:          Incoming JSON payload dict.
        existing_columns: Live column definitions from catalog.get_columns().

    Returns:
        DriftReport with one DriftItem per non-None payload key.
    """
    col_map: dict[str, ColumnDefinition] = {
        col.column_name: col for col in existing_columns
    }

    # Exclude system columns — the inspector never drifts on id / ingested_at.
    system_columns = {"id", "ingested_at"}

    report = DriftReport(target_table=target_table)

    for key, value in payload.items():
        if key in system_columns:
            continue

        existing = col_map.get(key)
        item = classify_drift(key, value, existing)

        if item is not None:
            report.drift_items.append(item)

    logger.debug(
        "build_drift_report: table=%s items=%d has_drift=%s",
        target_table,
        len(report.drift_items),
        report.has_drift,
    )
    return report

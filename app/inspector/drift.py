"""
app/inspector/drift.py
───────────────────────
DriftType enum, DriftItem / DriftReport dataclasses, Python→PostgreSQL type
inference, and the safe type-widening matrix.

Rules (from AGENT.md ## InspectorAgent Node):
- bool must be checked BEFORE int (bool is a subclass of int in Python).
- None values → skip, produce no DriftItem.
- Safe widening matrix applied when incoming inferred type differs from existing.
- No I/O — pure logic only. DB access is in catalog.py.
"""

from __future__ import annotations

import logging
from dataclasses import dataclass, field
from enum import Enum

from app.inspector.catalog import ColumnDefinition

logger = logging.getLogger(__name__)


# ── DriftType ─────────────────────────────────────────────────────────────────

class DriftType(str, Enum):
    """Classification of the schema drift detected for a single payload key."""

    NO_DRIFT      = "NO_DRIFT"       # Column exists, types compatible
    NEW_SCALAR    = "NEW_SCALAR"     # Column absent, value is a scalar
    NEW_NESTED    = "NEW_NESTED"     # Column absent, value is dict or list
    TYPE_WIDENING = "TYPE_WIDENING"  # Column exists, safe widening available
    TYPE_CONFLICT = "TYPE_CONFLICT"  # Column exists, incompatible type change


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


# ── Type inference ────────────────────────────────────────────────────────────


import re as _re

# ISO 8601 timestamp pattern — matches values like "2026-09-22T14:00:00Z" or
# "2026-09-22T14:00:00+05:30". These should infer TIMESTAMPTZ, not TEXT, so
# they produce NO_DRIFT against an existing TIMESTAMPTZ column rather than
# a false TYPE_CONFLICT.
_ISO8601_PATTERN = _re.compile(
    r'\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(\.\d+)?(Z|[+-]\d{2}:\d{2})'
)


# A seventh or later fraction digit that is not zero: PostgreSQL keeps microseconds.
_SUB_MICROSECOND = _re.compile(r'\.\d{6}\d*[1-9]')


def has_sub_microseconds(text: str) -> bool:
    """True if the time in *text* is finer than a PostgreSQL time type can hold."""
    return _SUB_MICROSECOND.search(text) is not None


def infer_pg_type(value: object) -> str | None:
    """Map a Python value to its PostgreSQL type string.

    Returns None when value is None — callers must skip None values entirely
    (produce no DriftItem).

    Order:
      1. None   → None (skip)
      2. bool   → BOOLEAN  (must precede int — bool is a subclass of int)
      3. int    → BIGINT
      4. float  → DOUBLE PRECISION
      5. str    → TIMESTAMPTZ if ISO 8601 timestamp pattern, else TEXT
      6. dict   → JSONB
      7. list   → JSONB
    """
    if value is None:
        return None
    if isinstance(value, bool):
        return "BOOLEAN"
    if isinstance(value, int):
        return "BIGINT"
    if isinstance(value, float):
        return "DOUBLE PRECISION"
    if isinstance(value, str):
        # fullmatch: ``$`` would also accept a trailing newline.
        if _ISO8601_PATTERN.fullmatch(value):
            return "TIMESTAMPTZ"
        return "TEXT"
    if isinstance(value, dict):
        return "JSONB"
    if isinstance(value, list):
        return "JSONB"
    logger.warning("infer_pg_type: unrecognised Python type %s — defaulting to TEXT", type(value))
    return "TEXT"


# ── Safe widening matrix ──────────────────────────────────────────────────────

# Maps (normalised existing_pg_type, incoming_inferred_type) → safe widening target.
# If a pair is not in this dict it is NOT a safe widening.
_SAFE_WIDENINGS: dict[tuple[str, str], str] = {
    ("integer",           "BIGINT"):           "BIGINT",
    ("smallint",          "integer"):          "integer",
    ("smallint",          "BIGINT"):           "BIGINT",
    ("character varying", "TEXT"):             "TEXT",
    ("real",              "DOUBLE PRECISION"): "DOUBLE PRECISION",
    # Numeric family — float value against any numeric/decimal/real column is
    # semantically compatible. Treat as NO_DRIFT or widening rather than conflict.
    # DOUBLE PRECISION incoming against NUMERIC/DECIMAL existing → widen to NUMERIC
    # so precision is preserved.
    ("numeric",           "DOUBLE PRECISION"): "numeric",
    ("decimal",           "DOUBLE PRECISION"): "decimal",
    # real → DOUBLE PRECISION already covered above.
    # DOUBLE PRECISION existing + DOUBLE PRECISION incoming → exact match, handled before widening.
}


def _normalise_pg_type(pg_type: str) -> str:
    """Lower-case, strip whitespace, and resolve PostgreSQL type aliases.

    PostgreSQL information_schema reports verbose names (e.g. "timestamp with
    time zone") while our inference produces canonical short names ("TIMESTAMPTZ").
    Normalise both sides to the same canonical form for comparison.
    """
    t = pg_type.strip().lower()
    # Resolve PostgreSQL verbose aliases → canonical short names
    _aliases = {
        "timestamp with time zone":    "timestamptz",
        "timestamp without time zone": "timestamp",
        "character varying":           "character varying",  # kept as-is (widening matrix uses it)
        "double precision":            "double precision",   # kept as-is
        "boolean":                     "boolean",
        "bigint":                      "bigint",
        "integer":                     "integer",
        "smallint":                    "smallint",
        "text":                        "text",
        "jsonb":                       "jsonb",
        "real":                        "real",
        "numeric":                     "numeric",
        "decimal":                     "decimal",
    }
    # Normalise our inferred short names to lowercase for matching
    _inferred_norm = {
        "timestamptz":      "timestamptz",
        "timestamp":        "timestamp",
        "bigint":           "bigint",
        "boolean":          "boolean",
        "double precision": "double precision",
        "text":             "text",
        "jsonb":            "jsonb",
        "numeric(18,4)":    "numeric",   # map inferred NUMERIC(18,4) → "numeric" for matrix lookup
        "numeric":          "numeric",
    }
    return _aliases.get(t) or _inferred_norm.get(t) or t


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

    # timestamptz would round a sub-microsecond timestamp, so it is text wherever that
    # choice is still open.  An existing timestamptz column is left alone: the INSERT
    # read-back dead-letters the row.
    if (
        inferred == "TIMESTAMPTZ"
        and has_sub_microseconds(value)
        and (existing_col is None
             or _normalise_pg_type(existing_col.data_type) != "timestamptz")
    ):
        inferred = "TEXT"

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
    existing_norm = _normalise_pg_type(existing_col.data_type)
    inferred_norm = _normalise_pg_type(inferred)

    # Exact match (case-insensitive) — no drift.  A whole number also fits a double
    # precision column; the INSERT read-back catches one too large to be exact.
    if existing_norm == inferred_norm or (existing_norm, inferred) == ("double precision", "BIGINT"):
        return DriftItem(
            column_name=column_name,
            drift_type=DriftType.NO_DRIFT,
            inferred_pg_type=inferred,
            existing_pg_type=existing_col.data_type,
            value_sample=sample,
        )

    # Check safe widening matrix.
    widened = _SAFE_WIDENINGS.get((existing_norm, inferred))
    if widened:
        return DriftItem(
            column_name=column_name,
            drift_type=DriftType.TYPE_WIDENING,
            inferred_pg_type=widened,
            existing_pg_type=existing_col.data_type,
            value_sample=sample,
        )

    # Incompatible type change.
    return DriftItem(
        column_name=column_name,
        drift_type=DriftType.TYPE_CONFLICT,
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

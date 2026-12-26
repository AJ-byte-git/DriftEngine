"""
app/semantic/naming_conventions.py
────────────────────────────────────
Layer 1 semantic analysis — pure naming convention pattern rules.

Rules (from AGENT.md ## SemanticAnalysisAgent Node):
- Pure functions only — no async, no I/O, no DB imports.
- A name only suggests a type.  It is used if a column of that type keeps the actual
  value exactly; otherwise the type inferred from the value is used.
- Returns a PostgreSQL type override string, or None if no pattern matches.
- Applied only to NEW_SCALAR and NEW_NESTED drift items.
- Patterns are checked in order; first match wins.
"""

from __future__ import annotations

import re
from datetime import datetime
from decimal import Decimal

from app.inspector.drift import DriftType, has_sub_microseconds


# ── Pattern table ─────────────────────────────────────────────────────────────
# Each entry: (check_fn, pg_type_override)
# check_fn receives the lower-cased column name and returns bool.
# Evaluated in order — first match wins.

def _ends_with(suffixes: tuple[str, ...]):
    return lambda name: name.endswith(suffixes)

def _starts_with(prefixes: tuple[str, ...]):
    return lambda name: any(name.startswith(p) for p in prefixes)


_LAYER1_RULES: list[tuple[callable, str]] = [
    # Temporal fields
    (_ends_with(("_at", "_time", "_timestamp", "_date")),   "TIMESTAMPTZ"),
    # Identifier / FK candidates.  A string such as "sess_8f3k2mXpQr" in session_id
    # is TEXT; apply_layer1() handles that.
    (_ends_with(("_id",)),                                   "BIGINT"),
    (lambda n: n.startswith("id_"),                          "BIGINT"),
    # Boolean flags
    (_starts_with(("is_", "has_", "can_", "was_")),          "BOOLEAN"),
    # Numeric aggregates
    (_ends_with(("_count", "_total", "_qty", "_quantity")),  "BIGINT"),
    # Monetary values
    (_ends_with(("_amount", "_price", "_cost", "_fee")),     "NUMERIC(18,4)"),
    # URL / URI strings
    (_ends_with(("_url", "_uri", "_link", "_href")),         "TEXT"),
    # Unstructured blobs
    (_ends_with(("_json", "_data", "_payload", "_meta")),    "JSONB"),
    # Fixed-format strings
    (_ends_with(("_code", "_key", "_token", "_hash")),       "TEXT"),
    # Event series
    (_ends_with(("_log", "_events", "_history", "_updates")), "JSONB"),
    # Contact fields
    (_ends_with(("_email", "_phone", "_address")),           "TEXT"),
]


# A date, optionally with a time and an offset — and nothing else.  PostgreSQL also reads
# "now", "today" or "infinity" as timestamps, and stores something other than the text.
_ISO_TIMESTAMP = re.compile(
    r"\d{4}-\d{2}-\d{2}([Tt ]\d{2}:\d{2}(:\d{2}(\.\d+)?)?([Zz]|[+-]\d{2}(:?\d{2})?)?)?"
)


def _holds(pg_type: str, value: object) -> bool:
    """True if a new column of *pg_type* keeps the JSON *value* exactly."""
    if pg_type == "TEXT":
        return True
    if pg_type == "JSONB":
        return isinstance(value, (dict, list))
    if pg_type == "BOOLEAN":
        return isinstance(value, bool)
    if pg_type == "TIMESTAMPTZ":
        if not isinstance(value, str) or not _ISO_TIMESTAMP.fullmatch(value):
            return False
        try:
            datetime.fromisoformat(value.upper())       # rejects month 13 and the like
        except ValueError:
            return False
        return not has_sub_microseconds(value)

    # The numeric types take JSON numbers only: "007" is not 7.
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return False
    if pg_type == "BIGINT":
        return isinstance(value, int) and -(2**63) <= value < 2**63
    number = Decimal(repr(value))                       # NUMERIC(18,4)
    return number.is_finite() and abs(number) < 10**14 and number == round(number, 4)


def apply_layer1(column_name: str, drift_type: DriftType, value: object = None) -> str | None:
    """Return a PostgreSQL type override for *column_name*, or None.

    Only applied to NEW_SCALAR and NEW_NESTED drift types.
    Pattern matching is case-insensitive (column name is lower-cased).

    With a *value*, the type of the first matching rule is returned only if it keeps
    that value exactly.  Otherwise the result is None, so the type inferred from the
    value is used — except that a string ``_id`` / ``id_`` is TEXT.  Every caller that
    creates a column must pass the value.

    Args:
        column_name: The payload key / column name to analyse.
        drift_type:  The drift type from the DriftReport.
        value:       The actual payload value.  Without it only the name is judged.

    Returns:
        A PostgreSQL type string or None if no pattern matches.
    """
    if drift_type not in (DriftType.NEW_SCALAR, DriftType.NEW_NESTED):
        return None

    name = column_name.lower()

    for check_fn, pg_type in _LAYER1_RULES:
        if check_fn(name):
            if value is None or _holds(pg_type, value):
                return pg_type
            if isinstance(value, str) and (name.endswith("_id") or name.startswith("id_")):
                return "TEXT"
            return None

    return None


def apply_layer1_to_all(
    columns: list[str],
    drift_type_map: dict[str, DriftType],
    value_map: dict[str, object] | None = None,
) -> dict[str, str]:
    """Apply Layer 1 to a list of column names.

    Args:
        columns:        Column names to check.
        drift_type_map: Mapping of column_name → DriftType.
        value_map:      Optional mapping of column_name → payload value.
                        Passed to apply_layer1() for value-aware rules.

    Returns:
        Dict of column_name → overridden PG type for columns that matched.
    """
    overrides: dict[str, str] = {}
    for col in columns:
        drift_type = drift_type_map.get(col)
        if drift_type is None:
            continue
        value = value_map.get(col) if value_map else None
        override = apply_layer1(col, drift_type, value)
        if override is not None:
            overrides[col] = override
    return overrides

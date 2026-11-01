"""
app/semantic/naming_conventions.py
────────────────────────────────────
Layer 1 semantic analysis — pure naming convention pattern rules.

Rules (from AGENT.md ## SemanticAnalysisAgent Node):
- Pure functions only — no async, no I/O, no DB imports.
- Returns a PostgreSQL type override string, or None if no pattern matches.
- Applied only to NEW_SCALAR and NEW_NESTED drift items.
- Patterns are checked in order; first match wins.
"""

from __future__ import annotations

from app.inspector.drift import DriftType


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
    # Identifier / FK candidates — _id suffix → BIGINT only when value is int.
    # String values like "sess_8f3k2mXpQr" in session_id, correlation_id, etc.
    # should NOT be overridden to BIGINT. The value-aware check is handled in
    # apply_layer1() via the optional `value` parameter.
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


def apply_layer1(column_name: str, drift_type: DriftType, value: object = None) -> str | None:
    """Return a PostgreSQL type override for *column_name*, or None.

    Only applied to NEW_SCALAR and NEW_NESTED drift types.
    Pattern matching is case-insensitive (column name is lower-cased).

    The optional *value* parameter enables value-aware overrides:
    - _id / id_ suffix → BIGINT only when value is an integer.
      String tokens like "sess_8f3k2mXpQr" in session_id, correlation_id etc.
      must NOT be overridden to BIGINT — fall through to TEXT instead.

    Args:
        column_name: The payload key / column name to analyse.
        drift_type:  The drift type from the DriftReport.
        value:       The actual payload value (optional). Used for value-aware rules.

    Returns:
        A PostgreSQL type string or None if no pattern matches.
    """
    if drift_type not in (DriftType.NEW_SCALAR, DriftType.NEW_NESTED):
        return None

    name = column_name.lower()

    for check_fn, pg_type in _LAYER1_RULES:
        if check_fn(name):
            # Value-aware guard for _id → BIGINT rule:
            # Only apply BIGINT override when the actual value is an integer.
            # String values (tokens, UUIDs, slugs) fall through to TEXT.
            if pg_type == "BIGINT" and (name.endswith("_id") or name.startswith("id_")):
                if value is not None and not isinstance(value, (int, bool)):
                    # Value is a string/float — skip BIGINT override, return TEXT
                    return "TEXT"
            return pg_type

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

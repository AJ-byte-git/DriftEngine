"""
app/ingestion/schema_normalizer.py
──────────────────────────────────
Validates and normalizes an adapter's output before it enters the gateway layer
(plan.md § Layer 1).  Every adapter goes through the same checks:

- ``target_table``: a safe SQL identifier (``[A-Za-z_][A-Za-z0-9_]{0,62}``) that is not
  one of DriftEngine's own tables, a PostgreSQL ``pg_*`` name or a reserved word.
- ``payload``: a non-empty ``dict`` whose top-level keys are safe SQL identifiers, stay
  distinct after lower-casing, and are not ``id``, ``ingested_at`` or a reserved word.

The table name and the top-level keys come back **lower-cased**, because they become
unquoted SQL identifiers and PostgreSQL folds those.  Everything after this point (rate
limit, idempotency hash, stream assignment, job record, graph) sees only that form.
Keys inside nested objects are data and are left alone.

Violations raise ``PayloadValidationError`` (HTTP 422) naming the table or key.
"""

from __future__ import annotations

import dataclasses
from typing import Any

from app.db.identifiers import (
    IDENTIFIER_RULE,
    MANAGED_COLUMNS,
    RESERVED_WORDS,
    is_reserved_table,
    is_safe_identifier,
)
from app.ingestion.errors import PayloadValidationError
from app.ingestion.models import NormalizedPayload

__all__ = ["NormalizedPayload", "validate"]


def _shown(name: str) -> str:
    """*name* quoted for an error message; a long one is cut."""
    return repr(name if len(name) <= 80 else name[:80] + "…")


def _normalize_table(table: Any) -> str:
    if not isinstance(table, str) or not table.strip():
        raise PayloadValidationError("Field 'table' must be a non-empty string.")
    if not is_safe_identifier(table):
        raise PayloadValidationError(
            f"Table name {_shown(table)} is not safe for use as an SQL identifier: "
            f"it must match {IDENTIFIER_RULE}."
        )
    if is_reserved_table(table):
        raise PayloadValidationError(
            f"Table {_shown(table)} is a system table and cannot be an ingest target."
        )
    if table.lower() in RESERVED_WORDS:
        raise PayloadValidationError(
            f"Table name {_shown(table)} is a reserved word in PostgreSQL. Use another name."
        )
    return table.lower()


def _normalize_keys(payload: dict[Any, Any]) -> dict[str, Any]:
    normalized: dict[str, Any] = {}
    original: dict[str, str] = {}
    for key, value in payload.items():
        if not is_safe_identifier(key):
            raise PayloadValidationError(
                f"Payload key {_shown(str(key))} is not safe for use as a column name: "
                f"it must match {IDENTIFIER_RULE}."
            )
        column = key.lower()
        if column in MANAGED_COLUMNS:
            raise PayloadValidationError(
                f"Payload key {_shown(key)} cannot be ingested: DriftEngine sets the column "
                f"{column!r} itself, so your value would be lost. Rename the key."
            )
        if column in RESERVED_WORDS:
            raise PayloadValidationError(
                f"Payload key {_shown(key)} is a reserved word in PostgreSQL and cannot be a "
                "column name. Rename the key."
            )
        if column in normalized:
            raise PayloadValidationError(
                f"Payload keys {_shown(original[column])} and {_shown(key)} are the same "
                "column name: column names are lower-cased."
            )
        normalized[column] = value
        original[column] = key
    return normalized


def validate(normalized: NormalizedPayload) -> NormalizedPayload:
    """Return *normalized* with lower-case names, or raise ``PayloadValidationError``."""
    table = _normalize_table(normalized.target_table)

    payload = normalized.payload
    if not isinstance(payload, dict) or not payload:
        raise PayloadValidationError("Field 'payload' must be a non-empty object.")

    return dataclasses.replace(
        normalized, target_table=table, payload=_normalize_keys(payload)
    )

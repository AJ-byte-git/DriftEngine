"""
app/ingestion/schema_normalizer.py
──────────────────────────────────
Validates an adapter's output before it enters the gateway layer
(plan.md § Layer 1).  Every adapter goes through the same checks:

- ``target_table`` — a non-empty string that is a safe SQL identifier (the same
  rule the inspector applies: ``[A-Za-z_][A-Za-z0-9_]*``).
- ``payload``      — a non-empty ``dict``.

Violations raise ``PayloadValidationError`` (HTTP 422).  The first two messages
are the ones ``/ingest`` has always returned.
"""

from __future__ import annotations

import re

from app.ingestion.errors import PayloadValidationError
from app.ingestion.models import NormalizedPayload
from app.inspector.catalog import _validate_identifier  # the existing identifier rule

__all__ = ["NormalizedPayload", "validate"]

# Same rule as the inspector's, but anchored with fullmatch: the inspector's
# ``re.match(r"^...$")`` lets a trailing newline through ("orders\n"), because
# ``$`` also matches just before a final "\n".
_IDENTIFIER = re.compile(r"[A-Za-z_][A-Za-z0-9_]*")


def validate(normalized: NormalizedPayload) -> NormalizedPayload:
    """Return *normalized* unchanged if valid, else raise ``PayloadValidationError``."""
    table = normalized.target_table
    if not isinstance(table, str) or not table.strip():
        raise PayloadValidationError("Field 'table' must be a non-empty string.")
    try:
        _validate_identifier(table)
        if _IDENTIFIER.fullmatch(table) is None:
            raise ValueError(
                f"Table name {table!r} contains characters that are not safe for "
                "use as an unquoted SQL identifier."
            )
    except ValueError as exc:
        raise PayloadValidationError(str(exc)) from exc

    payload = normalized.payload
    if not isinstance(payload, dict) or not payload:
        raise PayloadValidationError("Field 'payload' must be a non-empty object.")

    return normalized

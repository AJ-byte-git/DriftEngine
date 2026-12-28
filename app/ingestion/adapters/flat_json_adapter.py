"""
app/ingestion/adapters/flat_json_adapter.py
───────────────────────────────────────────
Today's body shape, passed straight through::

    {"table": "orders", "payload": {...}, "source_id": "crm"}   # source_id optional

Maps to ``NormalizedPayload(target_table=table, payload=payload, source_id=...)``.
``source_id`` falls back to ``"default"`` when absent; the route lets the
``X-Source-ID`` header override it.  ``table`` and ``payload`` are passed
through *unvalidated* when present (the schema normalizer judges them); when
absent they become ``""`` / ``{}`` so the normalizer reports the usual 422.
"""

from __future__ import annotations

import json
import math
from decimal import Decimal
from typing import Any

from app.ingestion.adapters.base_adapter import SourceAdapter
from app.ingestion.errors import MalformedBodyError, PayloadValidationError
from app.ingestion.models import InexactNumber, NormalizedPayload

DEFAULT_SOURCE_ID = "default"


def shown(name: str) -> str:
    """*name* quoted for an error message; a long one is cut."""
    return repr(name if len(name) <= 80 else name[:80] + "…")


def _unique_keys(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    """One JSON object.  ``json`` would keep the last of two equal keys and drop the rest."""
    obj = dict(pairs)
    if len(obj) != len(pairs):
        seen: set[str] = set()
        key = next(k for k, _ in pairs if k in seen or seen.add(k))
        raise PayloadValidationError(
            f"Duplicate key {shown(key)} in the JSON body: only one of its values would be kept."
        )
    return obj


def _exact_float(text: str) -> float | InexactNumber:
    """The float that is stored, as its shortest text, as exactly the number *text*."""
    number = float(text)
    try:
        exact = math.isfinite(number) and Decimal(repr(number)) == Decimal(text)
    except ArithmeticError:                                 # an absurd exponent
        exact = False
    return number if exact else InexactNumber()


def parse_json_body(raw_body: bytes) -> Any:
    """``json.loads`` with the ingestion layer's error types.

    Invalid JSON is 400.  A key that appears twice in one object, at any depth, is 422.
    A number that a float cannot keep comes back as an ``InexactNumber``, which
    ``schema_normalizer`` refuses (422) if it is part of the payload.
    """
    try:
        return json.loads(
            raw_body, object_pairs_hook=_unique_keys, parse_float=_exact_float,
            parse_constant=lambda _name: InexactNumber(),   # NaN, Infinity, -Infinity
        )
    # ValueError: JSONDecodeError, UnicodeDecodeError, an integer of over 4300 digits.
    except (ValueError, RecursionError) as exc:
        raise MalformedBodyError(f"Request body is not valid JSON: {exc}") from exc


def parse_envelope(raw_body: bytes, allowed: tuple[str, ...]) -> dict[str, Any]:
    """The body as an object with no top-level key outside *allowed* (422).

    For the adapters that reshape the body, where such a key would be dropped.
    """
    body = parse_json_body(raw_body)
    if not isinstance(body, dict):
        raise PayloadValidationError("Request body must be a JSON object.")
    unknown = next((k for k in body if k not in allowed), None)
    if unknown is not None:
        raise PayloadValidationError(
            f"Unknown top-level key {shown(unknown)}: this source's body may only have "
            f"{', '.join(map(repr, allowed))}."
        )
    return body


class FlatJsonAdapter(SourceAdapter):
    """Pass-through adapter for ``{"table": ..., "payload": {...}}`` bodies."""

    def normalize(self, raw_body: bytes) -> NormalizedPayload:
        body = parse_json_body(raw_body)
        if not isinstance(body, dict):
            raise PayloadValidationError("Request body must be a JSON object.")

        source_id = body.get("source_id")
        return NormalizedPayload(
            target_table=body.get("table"),  # type: ignore[arg-type]  # judged by schema_normalizer
            payload=body.get("payload"),  # type: ignore[arg-type]
            source_id=source_id if source_id is not None else DEFAULT_SOURCE_ID,  # type: ignore[arg-type]
        )

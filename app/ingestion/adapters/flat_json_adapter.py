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
from typing import Any

from app.ingestion.adapters.base_adapter import SourceAdapter
from app.ingestion.errors import MalformedBodyError, PayloadValidationError
from app.ingestion.models import NormalizedPayload

DEFAULT_SOURCE_ID = "default"


def parse_json_body(raw_body: bytes) -> Any:
    """``json.loads`` with the ingestion layer's error type (HTTP 400)."""
    try:
        return json.loads(raw_body)
    except (UnicodeDecodeError, json.JSONDecodeError, RecursionError) as exc:
        raise MalformedBodyError(f"Request body is not valid JSON: {exc}") from exc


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

"""
app/ingestion/adapters/nested_json_adapter.py
─────────────────────────────────────────────
A metadata envelope around the data::

    {"meta": {"table": "orders"}, "data": {"amount": 9.5}, "source_id": "crm"}

→ ``NormalizedPayload(target_table=meta.table, payload=data, source_id=...)``.
``source_id`` is optional.  Other keys inside ``meta`` are ignored; any other
top-level key is 422, because its value would be lost.  As with ``flat_json``, the
table name and the column names are judged by ``schema_normalizer``.
"""

from __future__ import annotations

from app.ingestion.adapters.base_adapter import SourceAdapter
from app.ingestion.adapters.flat_json_adapter import DEFAULT_SOURCE_ID, parse_envelope
from app.ingestion.errors import PayloadValidationError
from app.ingestion.models import NormalizedPayload


class NestedJsonAdapter(SourceAdapter):
    """``{"meta": {"table": ...}, "data": {...}}`` bodies."""

    def normalize(self, raw_body: bytes) -> NormalizedPayload:
        body = parse_envelope(raw_body, ("meta", "data", "source_id"))

        meta = body.get("meta")
        if not isinstance(meta, dict):
            raise PayloadValidationError("Field 'meta' must be an object with a 'table'.")
        data = body.get("data")
        if not isinstance(data, dict) or not data:
            raise PayloadValidationError("Field 'data' must be a non-empty object.")

        source_id = body.get("source_id")
        return NormalizedPayload(
            target_table=meta.get("table"),  # type: ignore[arg-type]  # judged by schema_normalizer
            payload=data,
            source_id=source_id if source_id is not None else DEFAULT_SOURCE_ID,
        )

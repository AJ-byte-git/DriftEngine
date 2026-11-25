"""
app/ingestion/adapters/nested_json_adapter.py
─────────────────────────────────────────────
Interface only — not implemented (plan.md § Layer 1).

Would unwrap a metadata envelope and read the target table from a nested field,
for example::

    {"meta": {"table": "orders", "source": "crm"}, "data": {...}}

→ ``NormalizedPayload(target_table=body["meta"]["table"], payload=body["data"], ...)``.

Selecting it through ``SOURCE_ADAPTERS`` makes ``/ingest`` answer **501**.
"""

from __future__ import annotations

from app.ingestion.adapters.base_adapter import SourceAdapter
from app.ingestion.errors import AdapterNotImplementedError
from app.ingestion.models import NormalizedPayload


class NestedJsonAdapter(SourceAdapter):
    """Stub: envelope-style JSON.  Raises ``AdapterNotImplementedError``."""

    def normalize(self, raw_body: bytes) -> NormalizedPayload:
        raise AdapterNotImplementedError(
            "The 'nested_json' source adapter is not implemented."
        )

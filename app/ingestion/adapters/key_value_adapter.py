"""
app/ingestion/adapters/key_value_adapter.py
───────────────────────────────────────────
Interface only — not implemented (plan.md § Layer 1).

Would convert a typed key/value array into a plain dict, for example::

    {"table": "orders", "fields": [{"key": "amount", "value": "9.5", "type": "float"}]}

→ ``NormalizedPayload(target_table="orders", payload={"amount": 9.5}, ...)``.

Selecting it through ``SOURCE_ADAPTERS`` makes ``/ingest`` answer **501**.
"""

from __future__ import annotations

from app.ingestion.adapters.base_adapter import SourceAdapter
from app.ingestion.errors import AdapterNotImplementedError
from app.ingestion.models import NormalizedPayload


class KeyValueAdapter(SourceAdapter):
    """Stub: ``[{key, value, type}]`` arrays.  Raises ``AdapterNotImplementedError``."""

    def normalize(self, raw_body: bytes) -> NormalizedPayload:
        raise AdapterNotImplementedError(
            "The 'key_value' source adapter is not implemented."
        )

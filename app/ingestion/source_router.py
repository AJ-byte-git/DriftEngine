"""
app/ingestion/source_router.py
──────────────────────────────
Resolves *who is sending* and picks the adapter that understands their body
(plan.md § Layer 1).

``source_id`` precedence: ``X-Source-ID`` header → ``source_id`` in the JSON
body → ``"default"``.  It must be 1–64 characters of ``[A-Za-z0-9_.-]``
(it ends up in Redis keys), otherwise ``InvalidSourceIdError`` (HTTP 400).

The adapter comes from ``settings.source_adapters`` (``source_id`` →
``"flat_json" | "nested_json" | "key_value"``).  A source that is not listed
uses ``flat_json``.  The body shapes (``source_id`` is optional in all three)::

    flat_json    {"table": "orders", "payload": {"amount": 9.5}}
    nested_json  {"meta": {"table": "orders"}, "data": {"amount": 9.5}}
    key_value    {"table": "orders",
                  "fields": [{"key": "amount", "value": "9.5", "type": "float"}]}
"""

from __future__ import annotations

import re

from app.config import settings
from app.ingestion.adapters.base_adapter import SourceAdapter
from app.ingestion.adapters.flat_json_adapter import (
    DEFAULT_SOURCE_ID,
    FlatJsonAdapter,
    parse_json_body,
)
from app.ingestion.adapters.key_value_adapter import KeyValueAdapter
from app.ingestion.adapters.nested_json_adapter import NestedJsonAdapter
from app.ingestion.errors import InvalidSourceIdError

SOURCE_ID_PATTERN = re.compile(r"[A-Za-z0-9_.-]{1,64}")

DEFAULT_ADAPTER = "flat_json"

ADAPTERS: dict[str, type[SourceAdapter]] = {
    "flat_json": FlatJsonAdapter,
    "nested_json": NestedJsonAdapter,
    "key_value": KeyValueAdapter,
}


def validate_source_id(value: object) -> str:
    """Return *value* if it is a valid source_id, else raise ``InvalidSourceIdError``."""
    if not isinstance(value, str) or SOURCE_ID_PATTERN.fullmatch(value) is None:
        raise InvalidSourceIdError(
            "source_id must be 1-64 characters from [A-Za-z0-9_.-]."
        )
    return value


def resolve_source_id(raw_body: bytes, header_value: str | None) -> str:
    """``X-Source-ID`` header, else ``source_id`` in the body, else ``"default"``.

    The body is only parsed when the header is absent.  Raises
    ``MalformedBodyError`` for invalid JSON (400) and ``InvalidSourceIdError`` (400).
    """
    if header_value is not None:
        return validate_source_id(header_value)

    body = parse_json_body(raw_body)
    if isinstance(body, dict) and body.get("source_id") is not None:
        return validate_source_id(body["source_id"])
    return DEFAULT_SOURCE_ID


def select_adapter(source_id: str) -> SourceAdapter:
    """The adapter configured for *source_id* (``flat_json`` when not listed)."""
    name = settings.source_adapters.get(source_id, DEFAULT_ADAPTER)
    return ADAPTERS[name]()

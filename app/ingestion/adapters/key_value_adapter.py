"""
app/ingestion/adapters/key_value_adapter.py
───────────────────────────────────────────
A list of typed fields::

    {"table": "orders", "source_id": "iot",
     "fields": [{"key": "amount", "value": "9.5", "type": "float"}]}

→ ``NormalizedPayload(target_table="orders", payload={"amount": 9.5}, ...)``.
``source_id`` is optional, and so is a field's ``type``: without it the value is used
as sent.  With it, the value is converted only when that is exact (``null`` is allowed
with any type):

    string    a JSON string
    integer   a JSON integer, or digits with an optional minus sign ("-42")
    float     a number or numeric string that keeps its value as a float
              (no nan, no inf, nothing that would be rounded)
    boolean   true / false, or "true" / "false"

Anything else is 422, and so is whatever would be lost on the way to a ``dict``: another
top-level or field key, a missing ``key`` or ``value``, the same key twice, an empty
list.  Messages name the key, never the value.
"""

from __future__ import annotations

import math
import re
from decimal import Decimal
from typing import Any, Callable

from app.ingestion.adapters.base_adapter import SourceAdapter
from app.ingestion.adapters.flat_json_adapter import (
    DEFAULT_SOURCE_ID,
    parse_envelope,
    parse_json_body,
    shown,
)
from app.ingestion.errors import PayloadValidationError
from app.ingestion.models import NormalizedPayload

_FIELD_KEYS = frozenset({"key", "value", "type"})

# Always used with fullmatch.  [0-9], not \d: int() and float() also read other digits,
# spaces, "_", "+" and "infinity".
_INTEGER = re.compile(r"-?[0-9]+")
_NUMBER = re.compile(r"-?[0-9]+(?:\.[0-9]+)?(?:[eE][+-]?[0-9]+)?")


# Each converter returns the converted value or raises ValueError / ArithmeticError.

def _to_string(value: Any) -> str:
    if isinstance(value, str):
        return value
    raise ValueError


def _to_integer(value: Any) -> int:
    if type(value) is int:                                  # not bool
        return value
    if isinstance(value, str) and _INTEGER.fullmatch(value):
        return int(value)                                   # ValueError past 4300 digits
    raise ValueError


def _to_float(value: Any) -> float:
    if isinstance(value, str) and _NUMBER.fullmatch(value):
        sent = Decimal(value)
    elif type(value) in (int, float):
        sent = Decimal(value)
    else:
        raise ValueError
    number = float(sent)
    # The float is stored as its shortest text (repr), so that must be the number sent.
    if not math.isfinite(number) or Decimal(repr(number)) != sent:
        raise ValueError
    return number


def _to_boolean(value: Any) -> bool:
    if isinstance(value, bool):
        return value
    if value in ("true", "false"):
        return value == "true"
    raise ValueError


_CONVERTERS: dict[str, Callable[[Any], Any]] = {
    "string": _to_string,
    "integer": _to_integer,
    "float": _to_float,
    "boolean": _to_boolean,
}


class KeyValueAdapter(SourceAdapter):
    """``{"table": ..., "fields": [{"key", "value", "type"}]}`` bodies."""

    def normalize(self, raw_body: bytes) -> NormalizedPayload:
        body = parse_envelope(raw_body, ("table", "source_id", "fields"))

        fields = body.get("fields")
        if not isinstance(fields, list) or not fields:
            raise PayloadValidationError("Field 'fields' must be a non-empty array.")

        payload: dict[str, Any] = {}
        sent_text: list[Any] | None = None
        for index, field in enumerate(fields):
            if not isinstance(field, dict):
                raise PayloadValidationError(f"fields[{index}] must be an object.")
            key = field.get("key")
            if not isinstance(key, str):
                raise PayloadValidationError(f"fields[{index}] needs a string 'key'.")
            name = f"Field {shown(key)}"
            extra = next((k for k in field if k not in _FIELD_KEYS), None)
            if extra is not None:
                raise PayloadValidationError(
                    f"{name} has an unknown property {shown(extra)}: only 'key', 'value' "
                    "and 'type' are allowed."
                )
            if "value" not in field:
                raise PayloadValidationError(f"{name} has no 'value'.")
            if key in payload:
                raise PayloadValidationError(
                    f"{name} appears twice: only one of its values would be kept."
                )

            value = field["value"]
            if "type" in field:
                kind = field["type"]
                if not isinstance(kind, str) or kind not in _CONVERTERS:
                    raise PayloadValidationError(
                        f"{name} has an unknown type: use {', '.join(_CONVERTERS)}, or no type."
                    )
                if kind == "float" and isinstance(value, float) and math.isfinite(value):
                    # json has already rounded a long number: judge the text that was sent.
                    if sent_text is None:
                        sent_text = parse_json_body(raw_body, parse_float=str)["fields"]
                    value = sent_text[index]["value"]
                if value is not None:
                    try:
                        value = _CONVERTERS[kind](value)
                    except (ValueError, ArithmeticError):
                        raise PayloadValidationError(
                            f"{name} has a value that cannot be converted to {kind} exactly."
                        ) from None
            payload[key] = value

        source_id = body.get("source_id")
        return NormalizedPayload(
            target_table=body.get("table"),  # type: ignore[arg-type]  # judged by schema_normalizer
            payload=payload,
            source_id=source_id if source_id is not None else DEFAULT_SOURCE_ID,
        )

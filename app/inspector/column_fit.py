"""
app/inspector/column_fit.py
───────────────────────────
Does an existing column hold a JSON value exactly?

``drift.classify_drift`` asks this first: a value the column can hold is not drift,
whatever JSON type it arrived as ("42" or 42 for a bigint column, "2026-01-02" for a
date column).  "Holds" means that the INSERT succeeds and that the read-back in
``app/execution/verified_insert.py`` finds the same value.  The read-back is the safety
net; a value that does not fit must be recognised here, before anything is executed.

Deliberately stricter than PostgreSQL's own input rules:

- A string with a leading zero or a plus sign is not a number.  "007" and "+15551234"
  are identifiers: storing 7 would lose something.
- A string is a time only in ISO form.  "now" and "infinity" are not kept as sent.
- A type that is not listed (interval, inet, arrays, enums, ...) is never said to fit.

Pure functions, no I/O.
"""

from __future__ import annotations

import json
import re
import struct
from datetime import datetime, time, timedelta, timezone
from decimal import Decimal

from app.inspector.catalog import ColumnDefinition

# What PostgreSQL and JSON regard as insignificant around a value.
_SPACE = " \t\n\r\v\f"

# The spellings PostgreSQL reads as a boolean.
BOOLEAN_TEXT = {
    True: frozenset({"t", "true", "y", "yes", "on", "1"}),
    False: frozenset({"f", "false", "n", "no", "off", "0"}),
}

INTEGER_RANGES = {
    "smallint": (-(2**15), 2**15 - 1),
    "integer": (-(2**31), 2**31 - 1),
    "bigint": (-(2**63), 2**63 - 1),
}

_INTEGER = re.compile(r"-?(0|[1-9][0-9]*)")
_NUMBER = re.compile(r"-?((0|[1-9][0-9]*)(\.[0-9]*)?|\.[0-9]+)([eE][+-]?[0-9]+)?")
# Braces, and a hyphen after any group of four digits, as PostgreSQL accepts them.
_UUID = re.compile(r"(\{)?([0-9a-fA-F]{4}-?){7}[0-9a-fA-F]{4}(?(1)\})")
_DATE = re.compile(r"[0-9]{4}-[0-9]{2}-[0-9]{2}")
_CLOCK = r"[0-9]{2}:[0-9]{2}(:[0-9]{2}(\.[0-9]+)?)?"
_TIME = re.compile(_CLOCK)
_TIMESTAMP = re.compile(
    _DATE.pattern + rf"([Tt ]{_CLOCK}([Zz]|[+-][0-9]{{2}}(:?[0-5][0-9])?)?)?"
)

# A seventh or later fraction digit that is not zero: PostgreSQL keeps microseconds.
_SUB_MICROSECOND = re.compile(r"\.\d{6}\d*[1-9]")


def has_sub_microseconds(text: str) -> bool:
    """True if the time in *text* is finer than a PostgreSQL time type can hold."""
    return _SUB_MICROSECOND.search(text) is not None


# ── Reading a JSON value as another type ──────────────────────────────────────

def parse_timestamp(value: object) -> datetime | None:
    """*value* as a timestamp that PostgreSQL reads the same way, or None.

    A date, optionally with a time and an offset, and nothing finer than a microsecond.
    """
    if not isinstance(value, str) or not _TIMESTAMP.fullmatch(value):
        return None
    if has_sub_microseconds(value):
        return None
    try:
        parsed = datetime.fromisoformat(value.upper())      # rejects month 13 and the like
        offset = parsed.utcoffset()
        if offset is not None:
            if abs(offset) >= timedelta(hours=16):          # PostgreSQL's limit
                return None
            parsed.astimezone(timezone.utc)                 # still a year from 1 to 9999
    except (ValueError, OverflowError):
        return None
    return parsed


def _parse_number(value: object) -> Decimal | None:
    """*value* with every digit it was sent with, or None if it is not a number."""
    if isinstance(value, bool):
        return None
    if isinstance(value, int):
        return Decimal(value)
    if isinstance(value, float):
        return Decimal(repr(value))
    if isinstance(value, str) and _NUMBER.fullmatch(text := value.strip(_SPACE)):
        try:
            return Decimal(text)
        except ArithmeticError:                             # an absurd exponent
            return None
    return None


def _parse_json_document(text: str) -> object:
    """The object or array written in *text*, or None if jsonb would not keep it."""
    def no_duplicates(pairs: list[tuple[str, object]]) -> dict:
        if len(document := dict(pairs)) != len(pairs):
            raise ValueError("duplicate key")
        return document

    def no_constants(name: str) -> None:
        raise ValueError(f"{name} is not JSON")

    try:
        document = json.loads(
            text, object_pairs_hook=no_duplicates, parse_constant=no_constants
        )
        plain = json.dumps(document, ensure_ascii=False, allow_nan=False)   # 1e400
        plain.encode()                                      # rejects a lone surrogate
    except (ValueError, RecursionError):
        return None
    return document if isinstance(document, (dict, list)) and "\\u0000" not in plain else None


# ── One check per family of types ─────────────────────────────────────────────

def _fits_text(value: object, limit: int | None) -> bool:
    if limit is None:
        return True
    if isinstance(value, float):
        value = format(Decimal(repr(value).removesuffix(".0")), "f")
    elif isinstance(value, bool):
        value = str(value).lower()
    elif not isinstance(value, str):
        value = json.dumps(value)
    return len(value) <= limit


def _fits_integer(value: object, kind: str) -> bool:
    number = _parse_number(value)
    if number is None or not number.is_finite():
        return False
    if isinstance(value, str) and not _INTEGER.fullmatch(value.strip(_SPACE)):
        return False                                        # PostgreSQL rejects "1.0"
    low, high = INTEGER_RANGES[kind]
    return low <= number <= high and number == int(number)


def _fits_numeric(value: object, precision: int | None, scale: int | None) -> bool:
    number = _parse_number(value)
    if number is None:
        return False
    if not number.is_finite():
        return precision is None or number.is_nan()
    _, digits, exponent = number.as_tuple()
    if precision is None:                                   # the limits of the type itself
        return number.adjusted() < 131072 and -exponent <= 16383
    if not number:
        return True
    significant = "".join(map(str, digits)).rstrip("0")
    decimals = -exponent - (len(digits) - len(significant))
    return decimals <= (scale or 0) and number.adjusted() < precision - (scale or 0)


def _fits_double(value: object) -> bool:
    if isinstance(value, float):
        return True
    number = _parse_number(value)
    return number is not None and Decimal(repr(float(number))) == number


def _fits_real(value: object) -> bool:
    """The same number in four bytes (0.1 is not), and in the six digits real guarantees."""
    if not _fits_double(value):
        return False
    wide = float(_parse_number(value))
    try:
        narrow = struct.unpack("f", struct.pack("f", wide))[0]
    except OverflowError:
        return False
    return narrow == wide == float(f"{wide:.6g}")


def _fits_time(value: object, kind: str, precision: int | None) -> bool:
    if not isinstance(value, str):
        return False
    text = value.strip(_SPACE)
    fraction = re.search(r"\.([0-9]+)", text)
    if fraction and len(fraction[1].rstrip("0")) > (6 if precision is None else precision):
        return False
    if kind == "time without time zone":
        try:
            time.fromisoformat(text)                        # rejects hour 25
        except ValueError:
            return False
        return _TIME.fullmatch(text) is not None
    parsed = parse_timestamp(text)
    if parsed is None:
        return False
    if kind == "date":
        return _DATE.fullmatch(text) is not None
    if kind == "timestamp without time zone":
        return not parsed.utcoffset()                       # the column drops the offset
    return True


# ── Public interface ──────────────────────────────────────────────────────────

def column_holds(column: ColumnDefinition, value: object) -> bool:
    """True if *column* keeps the non-null JSON *value* exactly."""
    kind = column.data_type.strip().lower()

    if kind in ("text", "character varying", "character"):
        return _fits_text(value, column.character_maximum_length)
    if kind in INTEGER_RANGES:
        return _fits_integer(value, kind)
    if kind == "numeric":
        return _fits_numeric(value, column.numeric_precision, column.numeric_scale)
    if kind == "double precision":
        return _fits_double(value)
    if kind == "real":
        return _fits_real(value)
    if kind == "boolean":
        return isinstance(value, bool) or (
            isinstance(value, str)
            and value.strip(_SPACE).lower() in BOOLEAN_TEXT[True] | BOOLEAN_TEXT[False]
        )
    if kind in ("date", "time without time zone", "timestamp without time zone",
                "timestamp with time zone"):
        return _fits_time(value, kind, column.datetime_precision)
    if kind == "uuid":
        return isinstance(value, str) and _UUID.fullmatch(value) is not None
    if kind in ("json", "jsonb"):
        return isinstance(value, (dict, list)) or (
            isinstance(value, str) and _parse_json_document(value) is not None
        )
    return False

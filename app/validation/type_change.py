"""
app/validation/type_change.py
─────────────────────────────
May ``ALTER COLUMN ... TYPE`` run?  Only if every value the column can hold survives it.

PostgreSQL converts 1.75 to bigint as 2 and reports success, so a type change is permitted
only when it is lossless for *any* value of the current type — whatever rows exist now.
Anything not listed here is refused; the statement then needs a human.

Reads information_schema and the parsed statement.  Never raises on a refused change.
"""

from __future__ import annotations

from typing import Any

from psycopg import AsyncConnection

from app.inspector.catalog import ColumnDefinition
from app.validation.syntax import get_parse_tree

# information_schema.data_type → the name pglast gives the same type.
_TYPE_NAMES = {
    "smallint": "int2", "integer": "int4", "bigint": "int8", "numeric": "numeric",
    "real": "float4", "double precision": "float8", "boolean": "bool", "text": "text",
    "character varying": "varchar", "character": "bpchar", "date": "date",
    "jsonb": "jsonb", "json": "json", "uuid": "uuid",
    "timestamp with time zone": "timestamptz", "timestamp without time zone": "timestamp",
    "time without time zone": "time", "time with time zone": "timetz",
}

_DATA_TYPES = {short: name for name, short in _TYPE_NAMES.items()}

# Changes of type that keep every value.  float → numeric is not one (15 digits survive),
# and neither is int8 → float8.
_WIDER = frozenset({
    ("int2", "int4"), ("int2", "int8"), ("int4", "int8"),
    ("int2", "numeric"), ("int4", "numeric"), ("int8", "numeric"),
    ("int2", "float4"), ("int2", "float8"), ("int4", "float8"), ("float4", "float8"),
    ("bpchar", "varchar"),
})

_DIGITS = {"int2": 5, "int4": 10, "int8": 19}


def _keeps(column: dict[str, Any], new: str, typmods: list[int]) -> bool:
    """True if every value of *column* is the same value as type *new* (with *typmods*)."""
    old = _TYPE_NAMES.get(column["data_type"])
    if new in ("text", "varchar") and not typmods:
        return True                     # every type has an exact text form
    if old != new and (old, new) not in _WIDER:
        return False
    if not typmods:
        return True
    if new == "varchar":
        length = column["character_maximum_length"]
        return length is not None and typmods[0] >= length
    if new == "numeric":
        precision, scale = typmods[0], typmods[1] if len(typmods) > 1 else 0
        if old in _DIGITS:
            return precision - scale >= _DIGITS[old]
        old_precision, old_scale = column["numeric_precision"], column["numeric_scale"]
        return (
            old_precision is not None
            and scale >= old_scale
            and precision - scale >= old_precision - old_scale
        )
    return False                        # timestamptz(0) rounds, for one


def _type_of(type_name: Any) -> tuple[str, list[int]]:
    """(name, typmods) of a parsed type.  An array or a non-integer typmod has no name."""
    if type_name.arrayBounds:
        return "", []
    typmods = [getattr(getattr(m, "val", None), "ival", None) for m in type_name.typmods or ()]
    if any(m is None for m in typmods):
        return "", []
    return type_name.names[-1].sval, typmods


def _type_command(sql: str) -> tuple[str, Any] | None:
    """(table, subcommand) of an ``ALTER COLUMN ... TYPE``; None for any other statement."""
    statement = get_parse_tree(sql)[0].stmt
    commands = getattr(statement, "cmds", None) or ()
    command = next((c for c in commands if c.subtype.name == "AT_AlterColumnType"), None)
    return None if command is None else (statement.relation.relname, command)


def column_after(sql: str) -> ColumnDefinition | None:
    """The column as *sql* would leave it, for ``column_fit.column_holds``.

    None if *sql* is not ``ALTER COLUMN ... TYPE`` or its type is not one listed above.
    *sql* must already have passed the allowlist.
    """
    found = _type_command(sql)
    if found is None:
        return None
    new, typmods = _type_of(found[1].def_.typeName)
    if new not in _DATA_TYPES:
        return None
    column = ColumnDefinition(
        column_name=found[1].name, data_type=_DATA_TYPES[new], ordinal_position=0,
        is_nullable="YES", udt_name=new,
    )
    if typmods and new == "numeric":
        column.numeric_precision = typmods[0]
        column.numeric_scale = typmods[1] if len(typmods) > 1 else 0
    elif typmods and new in ("varchar", "bpchar"):
        column.character_maximum_length = typmods[0]
    elif typmods:
        column.datetime_precision = typmods[0]
    return column


async def lossy_type_change(sql: str, conn: AsyncConnection) -> str | None:
    """Why *sql* could lose or alter existing values, or None if it cannot.

    None for every statement that is not ``ALTER COLUMN ... TYPE``.  *sql* must already
    have passed the allowlist.
    """
    found = _type_command(sql)
    if found is None:
        return None
    table, command = found
    name = command.name
    new, typmods = _type_of(command.def_.typeName)

    # USING may be the column, or the column cast straight to the new type.  A detour
    # (ratio::bigint::text) loses values even though the final type could hold them.
    using = command.def_.raw_default
    if type(using).__name__ == "TypeCast" and _type_of(using.typeName) == (new, []):
        using = using.arg
    if using is not None and type(using).__name__ != "ColumnRef":
        return f"USING converts {name!r} through another type"

    cur = await conn.execute(
        """
        SELECT data_type, numeric_precision, numeric_scale, character_maximum_length
        FROM information_schema.columns
        WHERE table_schema = 'public' AND table_name = %s AND column_name = %s
        """,
        (table, name),
    )
    row = await cur.fetchone()
    if row is None:
        return f"Column {name!r} does not exist in {table!r}"
    column = dict(zip(
        ("data_type", "numeric_precision", "numeric_scale", "character_maximum_length"), row
    ))
    if _keeps(column, new, typmods):
        return None
    target = new or "an array or unknown type"
    return (
        f"Changing {table}.{name} from {column['data_type']} to {target} could lose or "
        "alter existing values"
    )

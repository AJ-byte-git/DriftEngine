"""
app/db/identifiers.py
─────────────────────
The one rule for table and column names that come from a request.

DDL and INSERTs are built with *unquoted* identifiers, so PostgreSQL folds them to
lower case and cuts them at 63 bytes.  A name is therefore only usable if it is

- *safe*:      ``[A-Za-z_][A-Za-z0-9_]{0,62}``, nothing that could end the identifier;
- *canonical*: safe and already lower-case, i.e. exactly what PostgreSQL stores.

The gateway (``app.ingestion.schema_normalizer``) accepts safe names and lower-cases
them.  Everything behind it (validation, execution) accepts canonical names only.
"""

from __future__ import annotations

import re

from pglast import keywords

from app.db.metadata_tables import SYSTEM_TABLES

IDENTIFIER_RULE = "[A-Za-z_][A-Za-z0-9_]{0,62}"

# Always used with fullmatch: ``$`` would also accept a trailing newline.
_SAFE = re.compile(IDENTIFIER_RULE)

# Columns that every bootstrapped table has and that DriftEngine fills itself.
MANAGED_COLUMNS = frozenset({"id", "ingested_at"})

# Words PostgreSQL refuses as an unquoted table or column name, from its own grammar:
# the "reserved" and "reserved (can be function or type)" categories.  Words of the
# other two categories ("name", "value", "position", ...) work.
RESERVED_WORDS = frozenset(keywords.RESERVED_KEYWORDS | keywords.TYPE_FUNC_NAME_KEYWORDS)


def is_safe_identifier(name: object) -> bool:
    return isinstance(name, str) and _SAFE.fullmatch(name) is not None


def is_canonical_identifier(name: object) -> bool:
    return is_safe_identifier(name) and name == name.lower()  # type: ignore[union-attr]


def is_reserved_table(name: str) -> bool:
    """True for tables that must never be an ingest target.

    DriftEngine's own tables, and every ``pg_*`` name: ``pg_catalog`` is searched before
    ``public``, so an unquoted ``pg_authid`` means the system catalog even when a table
    ``public.pg_authid`` exists.
    """
    lowered = name.lower()
    return lowered in SYSTEM_TABLES or lowered.startswith("pg_")


def check_target_table(name: object) -> None:
    """Raise ``ValueError`` unless *name* is canonical and not reserved."""
    if not is_canonical_identifier(name):
        raise ValueError(
            f"Table name {name!r:.100} is not a lower-case SQL identifier ({IDENTIFIER_RULE})."
        )
    if is_reserved_table(name):  # type: ignore[arg-type]
        raise ValueError(f"Table {name!r} is reserved and cannot be an ingest target.")

"""
app/validation/allowlist.py
────────────────────────────
Stage 2 of the ValidationAgent: AST-based statement gate.

The SQL that arrives here was written by the rule engine, by ``insert_builder`` or by an
LLM whose prompt contained payload content, so nothing about it is trusted.  Permitted:

    ALTER TABLE t ADD COLUMN c type [DEFAULT expr] [NULL | NOT NULL]
    ALTER TABLE t ALTER COLUMN c TYPE type [USING c::type]
    INSERT INTO t (c, ...) VALUES (expr, ...) [RETURNING expr, ...]

- Exactly one statement, and exactly one ALTER TABLE subcommand.
- *t* is an unqualified (or ``public``) ordinary table that may be an ingest target.
- *expr* is built from constants, parameters, columns, casts, operators and a short list
  of pure functions.  No subqueries and no other function calls, so a statement can
  neither read other tables or files nor have side effects.
- INSERT: one row, no WITH, no ON CONFLICT.

``check_ddl_target`` and ``check_insert`` also compare the statement with what it
was generated for.  Everything is checked on the AST, never by string matching.

failure_stage is always "ALLOWLIST".  Returns ValidationResult and never raises.
"""

from __future__ import annotations

import logging
import re
from collections.abc import Iterator
from typing import Any

from pglast import ast

from app.db.identifiers import check_target_table, is_canonical_identifier
from app.validation.syntax import ValidationResult, get_parse_tree

logger = logging.getLogger(__name__)

# AST nodes an expression may contain.  Everything else (SubLink, SelectStmt, ...) is
# rejected; FuncCall and TypeName are looked at more closely in _check_expression.
_EXPRESSION_NODES = frozenset({
    "A_Const", "Integer", "Float", "Boolean", "String", "BitString",
    "ParamRef", "ColumnRef", "A_Star", "SetToDefault", "SQLValueFunction",
    "TypeCast", "TypeName", "A_Expr", "BoolExpr", "NullTest", "BooleanTest",
    "CoalesceExpr", "MinMaxExpr", "CaseExpr", "CaseWhen", "A_ArrayExpr", "FuncCall",
})

# Built-in functions without side effects that a conversion may need.
_PURE_FUNCTIONS = frozenset({
    "abs", "btrim", "ceil", "date_trunc", "floor", "jsonb_build_object", "left", "lower",
    "ltrim", "now", "replace", "right", "round", "rtrim", "substr", "substring",
    "timezone", "to_char", "to_date", "to_json", "to_jsonb", "to_number", "to_timestamp",
    "trunc", "upper",
})

_COLUMN_CONSTRAINTS = frozenset({"CONSTR_NULL", "CONSTR_NOTNULL", "CONSTR_DEFAULT"})

# The parts of a SelectStmt that a plain VALUES list leaves empty.
_SELECT_CLAUSES = (
    "distinctClause", "intoClause", "targetList", "fromClause", "whereClause", "groupClause",
    "havingClause", "windowClause", "sortClause", "limitOffset", "limitCount",
    "lockingClause", "withClause", "larg", "rarg",
)


class _Rejected(Exception):
    """The statement is not permitted; the message is the failure reason."""


# ── AST helpers ───────────────────────────────────────────────────────────────

def _kind(node: Any) -> str:
    return type(node).__name__


def _walk(node: Any) -> Iterator[Any]:
    """*node* and every AST node below it."""
    if isinstance(node, (tuple, list)):
        for item in node:
            yield from _walk(item)
    elif isinstance(node, ast.Node):
        yield node
        for slot in node:
            yield from _walk(getattr(node, slot))


def _names(parts: Any) -> list[str]:
    """The strings of a qualified name (``pg_catalog.numeric``)."""
    return [part.sval for part in parts]


def _check_builtin(parts: Any, what: str) -> str:
    """The last part of a name that is unqualified or in ``pg_catalog``."""
    names = _names(parts)
    if len(names) > 2 or (len(names) == 2 and names[0] != "pg_catalog"):
        raise _Rejected(f"{what} {'.'.join(names)!r} is not a built-in")
    return names[-1]


def _check_expression(expression: Any) -> None:
    for node in _walk(expression):
        kind = _kind(node)
        if kind not in _EXPRESSION_NODES:
            raise _Rejected(f"{kind} is not permitted in an expression")
        if kind == "TypeName":
            _check_builtin(node.names, "Type")
        elif kind == "FuncCall":
            function = _check_builtin(node.funcname, "Function")
            if function not in _PURE_FUNCTIONS:
                raise _Rejected(f"Function {function!r} is not permitted")


def _check_using(expression: Any, column: str) -> None:
    """USING may only cast the column itself: ``USING NULL`` would erase its values."""
    _check_expression(expression)
    while _kind(expression) == "TypeCast" and not expression.typeName.typmods:
        expression = expression.arg
    if _kind(expression) != "ColumnRef" or [
        getattr(part, "sval", None) for part in expression.fields
    ] != [column]:
        raise _Rejected("USING may only cast the column itself")


def _check_relation(relation: Any) -> str:
    """The table name, if it is one that may be an ingest target."""
    if relation.catalogname or relation.schemaname not in (None, "public"):
        raise _Rejected("The table must be in the public schema")
    try:
        check_target_table(relation.relname)
    except ValueError as exc:
        raise _Rejected(str(exc)) from exc
    return relation.relname


# ── Statements ────────────────────────────────────────────────────────────────

def _check_alter_table(stmt: Any) -> tuple[str, str, str]:
    """(operation, table, column) of a permitted ALTER TABLE."""
    if stmt.objtype.name != "OBJECT_TABLE":
        raise _Rejected("Only ordinary tables can be altered")
    table = _check_relation(stmt.relation)

    commands = stmt.cmds or ()
    for command in commands:
        if command.subtype.name not in ("AT_AddColumn", "AT_AlterColumnType"):
            raise _Rejected(
                f"ALTER TABLE subcommand {command.subtype.name!r} is not permitted. "
                "Only ADD COLUMN and ALTER COLUMN TYPE are allowed."
            )
    if len(commands) != 1:
        raise _Rejected(f"Expected exactly one ALTER TABLE subcommand, found {len(commands)}")
    command = commands[0]
    definition = command.def_

    _check_expression(definition.typeName)
    if command.subtype.name == "AT_AlterColumnType":
        if definition.raw_default is not None:
            _check_using(definition.raw_default, command.name)
        return "ALTER_COLUMN_TYPE", table, command.name

    for constraint in definition.constraints or ():
        if constraint.contype.name not in _COLUMN_CONSTRAINTS:
            raise _Rejected(f"Column constraint {constraint.contype.name!r} is not permitted")
        _check_expression(constraint.raw_expr)          # DEFAULT
    return "ADD_COLUMN", table, definition.colname


def _check_insert(stmt: Any) -> tuple[str, str, list[str]]:
    """("INSERT", table, columns) of a permitted INSERT."""
    table = _check_relation(stmt.relation)
    if stmt.withClause:
        raise _Rejected("INSERT ... WITH is not permitted")
    if stmt.onConflictClause:
        raise _Rejected("INSERT ... ON CONFLICT is not permitted")

    source = stmt.selectStmt
    if (
        _kind(source) != "SelectStmt"
        or any(getattr(source, clause) for clause in _SELECT_CLAUSES)
        or len(source.valuesLists or ()) != 1
    ):
        raise _Rejected("INSERT must have exactly one row of VALUES")
    if not stmt.cols:
        raise _Rejected("INSERT must name its columns")
    if any(target.indirection for target in stmt.cols):
        raise _Rejected("INSERT columns must be plain names")
    if len(stmt.cols) != len(source.valuesLists[0]):
        raise _Rejected("INSERT must have one value per column")

    _check_expression(source.valuesLists[0])
    for target in stmt.returningList or ():
        _check_expression(target.val)
    return "INSERT", table, [target.name for target in stmt.cols]


def _inspect(sql: str) -> tuple[str, str, Any]:
    """Check *sql* and return (operation, table, column or columns).  Raises _Rejected."""
    # The parser sees %s as $n, as PostgreSQL will.  Any other % would be rewritten by
    # psycopg but not here, and the checked text would not be the executed text.
    if re.search(r"%(?!s)", sql):
        raise _Rejected("'%' is only permitted in a %s placeholder")
    tree = get_parse_tree(sql)
    if not tree:
        raise _Rejected("Could not parse SQL for allowlist check")
    if len(tree) != 1:
        raise _Rejected(f"Expected exactly one SQL statement, found {len(tree)}")

    stmt = tree[0].stmt
    if _kind(stmt) == "InsertStmt":
        return _check_insert(stmt)
    if _kind(stmt) == "AlterTableStmt":
        if "%" in sql:
            raise _Rejected("'%' is not permitted in DDL")      # DDL runs without parameters
        return _check_alter_table(stmt)
    raise _Rejected(f"Statement type {_kind(stmt)!r} is not permitted")


# ── Public checks ─────────────────────────────────────────────────────────────

def _result(check, *args: Any) -> ValidationResult:
    try:
        check(*args)
    except _Rejected as exc:
        reason = str(exc)
    except Exception as exc:  # noqa: BLE001 — an AST we do not understand is not permitted
        logger.warning("allowlist: could not inspect statement (%s: %s)", type(exc).__name__, exc)
        reason = f"Could not inspect statement: {type(exc).__name__}"
    else:
        return ValidationResult(passed=True)
    logger.debug("allowlist: rejected: %s", reason)
    return ValidationResult(passed=False, failure_reason=reason, failure_stage="ALLOWLIST")


def check_allowlist(sql: str) -> ValidationResult:
    """Is *sql* one permitted statement?  Says nothing about whether it is the right one."""
    return _result(_inspect, sql)


def check_ddl_target(
    sql: str, table: str, column: str, *, type_change_only: bool = False
) -> ValidationResult:
    """``check_allowlist``, and *sql* is DDL for exactly *table*.*column*.

    *type_change_only* (TYPE_CONFLICT) refuses ADD COLUMN: nothing would write the value
    into a second column, so it could not make the payload ingestible.
    """
    def check() -> None:
        operation, found_table, found_column = _inspect(sql)
        if operation == "INSERT":
            raise _Rejected("Expected ALTER TABLE, found INSERT")
        if found_table != table:
            raise _Rejected(f"DDL is for table {found_table!r}, expected {table!r}")
        if type_change_only and operation != "ALTER_COLUMN_TYPE":
            raise _Rejected("A type conflict may only be resolved by ALTER COLUMN ... TYPE")
        if not is_canonical_identifier(found_column) or found_column != column:
            raise _Rejected(f"DDL is for column {found_column!r:.100}, expected {column!r:.100}")

    return _result(check)


def check_insert(sql: str, table: str | None = None) -> ValidationResult:
    """``check_allowlist``, and *sql* is an INSERT (into exactly *table*, if given)."""
    def check() -> None:
        operation, found_table, _ = _inspect(sql)
        if operation != "INSERT":
            raise _Rejected("Expected INSERT, found ALTER TABLE")
        if table is not None and found_table != table:
            raise _Rejected(f"INSERT is into table {found_table!r}, expected {table!r}")

    return _result(check)


def insert_returns_id(sql: str) -> bool:
    """Is ``id`` the first thing an INSERT that has passed ``check_insert`` returns?"""
    returning = get_parse_tree(sql)[0].stmt.returningList
    if not returning or _kind(returning[0].val) != "ColumnRef":
        return False
    return getattr(returning[0].val.fields[-1], "sval", None) == "id"


def insert_columns(sql: str) -> list[str]:
    """Column names of an INSERT that has passed ``check_insert``."""
    return _inspect(sql)[2]

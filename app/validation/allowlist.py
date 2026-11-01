"""
app/validation/allowlist.py
────────────────────────────
Stage 2 of the ValidationAgent: AST-based statement type gate.

Rules (from AGENT.md ## ValidationAgent Node):
- Extract statement type from AST — NOT string matching.
- Permit ONLY:
    ALTER TABLE ... ADD COLUMN ...
    ALTER TABLE ... ALTER COLUMN ... TYPE ...
    INSERT INTO ...
- Reject unconditionally:
    DROP, TRUNCATE, DELETE, UPDATE, CREATE, GRANT, REVOKE, COPY, SET, DO
- failure_stage: "ALLOWLIST"
- Returns ValidationResult — never raises.

pglast AST node types used:
  AlterTableStmt  → ALTER TABLE statements
    AlterTableCmd subtype:
      AT_AddColumn  (14) → ADD COLUMN
      AT_AlterColumnType (0) → ALTER COLUMN TYPE
  InsertStmt      → INSERT INTO
"""

from __future__ import annotations

import logging

from app.validation.syntax import ValidationResult, get_parse_tree

logger = logging.getLogger(__name__)

# pglast AlterTableCmd subtype constants
# These are stable across PostgreSQL versions supported by pglast.
_AT_ADD_COLUMN       = "AT_AddColumn"
_AT_ALTER_COLUMN_TYPE = "AT_AlterColumnType"

# Permitted top-level AST node types → human-readable label
_PERMITTED_NODES: dict[str, str] = {
    "AlterTableStmt": "ALTER TABLE",
    "InsertStmt":     "INSERT INTO",
}

# Blocked statement node types — detected and explicitly rejected
_BLOCKED_NODES: frozenset[str] = frozenset({
    "DropStmt",
    "TruncateStmt",
    "DeleteStmt",
    "UpdateStmt",
    "CreateStmt",
    "GrantStmt",
    "RevokeStmt",       # covered by GrantStmt is_grant=False in pglast
    "CopyStmt",
    "VariableSetStmt",  # SET
    "DoStmt",
    "TransactionStmt",
    "CreateTableAsStmt",
    "CreateIndexStmt",
    "AlterTableMoveAllStmt",
    "VacuumStmt",
    "ExplainStmt",
    "SelectStmt",
    "CreateExtensionStmt",
})


def _get_top_node_type(tree) -> str | None:
    """Extract the top-level AST node type string from a pglast parse tree."""
    try:
        if not tree:
            return None
        stmt = tree[0]
        # pglast returns RawStmt wrappers in newer versions
        if hasattr(stmt, "stmt"):
            inner = stmt.stmt
        elif isinstance(stmt, dict):
            # Older pglast returns dicts
            raw = stmt.get("RawStmt", {})
            inner_dict = raw.get("stmt", {})
            if inner_dict:
                return next(iter(inner_dict.keys()), None)
            return None
        else:
            inner = stmt

        return type(inner).__name__
    except Exception as exc:
        logger.debug("_get_top_node_type: failed to extract node type — %s", exc)
        return None


def _get_alter_table_cmd_types(tree) -> list[str]:
    """Return the list of AlterTableCmd subtype names from an AlterTableStmt."""
    try:
        stmt = tree[0]
        if hasattr(stmt, "stmt"):
            alter = stmt.stmt
        else:
            return []

        cmds = alter.cmds
        if cmds is None:
            return []

        result = []
        for cmd in cmds:
            subtype = getattr(cmd, "subtype", None)
            if subtype is not None:
                result.append(subtype.name if hasattr(subtype, "name") else str(subtype))
        return result
    except Exception as exc:
        logger.debug("_get_alter_table_cmd_types: %s", exc)
        return []


def check_allowlist(sql: str) -> ValidationResult:
    """Check *sql* against the permitted statement type allowlist.

    Must be called after check_syntax() — assumes *sql* is parseable.

    Args:
        sql: A syntactically valid SQL string.

    Returns:
        ValidationResult with passed=True if the statement is permitted,
        or passed=False with failure_stage="ALLOWLIST" if blocked.
    """
    tree = get_parse_tree(sql)
    if tree is None:
        return ValidationResult(
            passed=False,
            failure_reason="Could not parse SQL for allowlist check",
            failure_stage="ALLOWLIST",
        )

    node_type = _get_top_node_type(tree)
    logger.debug("check_allowlist: node_type=%s", node_type)

    # ── Explicit block list ───────────────────────────────────────────────────
    if node_type in _BLOCKED_NODES:
        return ValidationResult(
            passed=False,
            failure_reason=f"Statement type {node_type!r} is not permitted",
            failure_stage="ALLOWLIST",
        )

    # ── INSERT INTO ───────────────────────────────────────────────────────────
    if node_type == "InsertStmt":
        logger.debug("check_allowlist: passed — INSERT INTO")
        return ValidationResult(passed=True)

    # ── ALTER TABLE ───────────────────────────────────────────────────────────
    if node_type == "AlterTableStmt":
        cmd_types = _get_alter_table_cmd_types(tree)
        logger.debug("check_allowlist: AlterTableStmt cmd_types=%s", cmd_types)

        for cmd_type in cmd_types:
            if cmd_type not in (_AT_ADD_COLUMN, _AT_ALTER_COLUMN_TYPE):
                return ValidationResult(
                    passed=False,
                    failure_reason=(
                        f"ALTER TABLE subcommand {cmd_type!r} is not permitted. "
                        f"Only ADD COLUMN and ALTER COLUMN TYPE are allowed."
                    ),
                    failure_stage="ALLOWLIST",
                )

        if not cmd_types:
            return ValidationResult(
                passed=False,
                failure_reason="ALTER TABLE statement has no recognised subcommands",
                failure_stage="ALLOWLIST",
            )

        logger.debug("check_allowlist: passed — ALTER TABLE")
        return ValidationResult(passed=True)

    # ── Unknown / unpermitted node type ───────────────────────────────────────
    return ValidationResult(
        passed=False,
        failure_reason=f"Statement type {node_type!r} is not on the permitted list",
        failure_stage="ALLOWLIST",
    )

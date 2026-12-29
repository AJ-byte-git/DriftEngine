"""
app/validation/schema_diff.py
──────────────────────────────
Stage 3 of the ValidationAgent: live information_schema confirmation.

Rules (docs/architecture/guide.md § ValidationAgent Node):
- Re-query information_schema.columns — NEVER use cached snapshot.
- For ADD COLUMN: confirm column does NOT yet exist.
- For ALTER COLUMN TYPE: confirm column exists AND current type matches
  DriftItem.existing_pg_type AND the change keeps every existing value
  (type_change.py).
- failure_stage: "SCHEMA_DIFF"
- Schema diff check is SKIPPED for INSERT rewrites from HealingAgent
  (syntax + allowlist only).
- Returns ValidationResult — never raises.
- information_schema only — never pg_catalog.
"""

from __future__ import annotations

import logging

from psycopg import AsyncConnection

from app.validation.syntax import ValidationResult, get_parse_tree
from app.validation.type_change import lossy_type_change

logger = logging.getLogger(__name__)


def _extract_alter_table_info(sql: str) -> dict | None:
    """Extract table name, column name, and operation type from an ALTER TABLE statement.

    Returns dict with keys: table_name, column_name, operation
    where operation is "ADD_COLUMN" or "ALTER_COLUMN_TYPE", or None on failure.
    """
    try:
        tree = get_parse_tree(sql)
        if not tree:
            return None

        stmt = tree[0]
        if hasattr(stmt, "stmt"):
            alter = stmt.stmt
        else:
            return None

        node_type = type(alter).__name__
        if node_type != "AlterTableStmt":
            return None

        relation = alter.relation
        table_name = relation.relname if hasattr(relation, "relname") else None

        cmds = alter.cmds
        if not cmds:
            return None

        cmd = cmds[0]
        subtype = getattr(cmd, "subtype", None)
        subtype_name = subtype.name if hasattr(subtype, "name") else str(subtype)

        if subtype_name == "AT_AddColumn":
            col_def = cmd.def_
            col_name = col_def.colname if hasattr(col_def, "colname") else None
            return {
                "table_name": table_name,
                "column_name": col_name,
                "operation": "ADD_COLUMN",
            }

        if subtype_name == "AT_AlterColumnType":
            col_name = cmd.name
            return {
                "table_name": table_name,
                "column_name": col_name,
                "operation": "ALTER_COLUMN_TYPE",
            }

        return None

    except Exception as exc:
        logger.debug("_extract_alter_table_info: failed — %s", exc)
        return None


async def check_schema_diff(
    sql: str,
    existing_pg_type: str | None,
    conn: AsyncConnection,
) -> ValidationResult:
    """Confirm the proposed ALTER TABLE is consistent with the live schema.

    For ADD COLUMN:
        Column must NOT already exist.
    For ALTER COLUMN TYPE:
        Column must exist AND its current type must match existing_pg_type.

    This check is only run for DDL statements — INSERT rewrites skip it.

    Args:
        sql:              The validated DDL statement.
        existing_pg_type: The expected current column type (from DriftItem).
                          Required for ALTER COLUMN TYPE; unused for ADD COLUMN.
        conn:             Open psycopg3 AsyncConnection (fresh query — no cache).

    Returns:
        ValidationResult with passed=True if consistent, else passed=False
        with failure_stage="SCHEMA_DIFF".
    """
    info = _extract_alter_table_info(sql)

    if info is None:
        # Not an ALTER TABLE (e.g. INSERT) — no schema diff needed.
        logger.debug("check_schema_diff: not ALTER TABLE — skipping")
        return ValidationResult(passed=True)

    table_name = info["table_name"]
    column_name = info["column_name"]
    operation = info["operation"]

    if not table_name or not column_name:
        return ValidationResult(
            passed=False,
            failure_reason="Could not extract table/column name from DDL for schema diff",
            failure_stage="SCHEMA_DIFF",
        )

    # Live query — never cached.
    try:
        cur = await conn.execute(
            """
            SELECT data_type
            FROM information_schema.columns
            WHERE table_schema = 'public'
              AND table_name   = %s
              AND column_name  = %s
            """,
            (table_name, column_name),
        )
        row = await cur.fetchone()
    except Exception as exc:
        logger.error("check_schema_diff: DB query failed — %s", exc)
        return ValidationResult(
            passed=False,
            failure_reason=f"Schema diff DB query failed: {exc}",
            failure_stage="SCHEMA_DIFF",
        )

    # ── ADD COLUMN: column must NOT exist ─────────────────────────────────────
    if operation == "ADD_COLUMN":
        if row is not None:
            logger.debug(
                "check_schema_diff: ADD_COLUMN rejected — %s.%s already exists",
                table_name, column_name,
            )
            return ValidationResult(
                passed=False,
                failure_reason=(
                    f"Column {column_name!r} already exists in {table_name!r}. "
                    "ADD COLUMN would fail."
                ),
                failure_stage="SCHEMA_DIFF",
            )
        logger.debug("check_schema_diff: ADD_COLUMN passed — column absent")
        return ValidationResult(passed=True)

    # ── ALTER COLUMN TYPE: column must exist and type must match ──────────────
    if operation == "ALTER_COLUMN_TYPE":
        if row is None:
            return ValidationResult(
                passed=False,
                failure_reason=(
                    f"Column {column_name!r} does not exist in {table_name!r}. "
                    "ALTER COLUMN TYPE cannot proceed."
                ),
                failure_stage="SCHEMA_DIFF",
            )

        live_type = row[0].strip().lower()

        if existing_pg_type is not None:
            expected = existing_pg_type.strip().lower()
            if live_type != expected:
                logger.debug(
                    "check_schema_diff: ALTER_COLUMN_TYPE rejected — "
                    "live type %r != expected %r for %s.%s",
                    live_type, expected, table_name, column_name,
                )
                return ValidationResult(
                    passed=False,
                    failure_reason=(
                        f"Column {column_name!r} in {table_name!r} has type "
                        f"{live_type!r} but expected {expected!r}. "
                        "Schema may have changed since drift was detected."
                    ),
                    failure_stage="SCHEMA_DIFF",
                )

        try:
            reason = await lossy_type_change(sql, conn)
        except Exception as exc:  # noqa: BLE001 — unproven is not permitted
            logger.error("check_schema_diff: type change check failed — %s", exc)
            reason = f"Could not check the type change: {type(exc).__name__}"
        if reason is not None:
            logger.info("check_schema_diff: ALTER_COLUMN_TYPE rejected — %s", reason)
            return ValidationResult(
                passed=False, failure_reason=reason, failure_stage="SCHEMA_DIFF"
            )

        logger.debug("check_schema_diff: ALTER_COLUMN_TYPE passed")
        return ValidationResult(passed=True)

    return ValidationResult(passed=True)

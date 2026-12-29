"""
app/validation/syntax.py
─────────────────────────
Stage 1 of the ValidationAgent: pglast AST parse.

Rules (docs/architecture/guide.md § ValidationAgent Node):
- Parse using pglast.
- Reject if parse fails, empty, whitespace-only, or more than one statement.
- failure_stage: "SYNTAX"
- Returns ValidationResult — never raises exceptions out of this module.
- No knowledge of LLM, DLQ, or schema_migration_log.
"""

from __future__ import annotations

import logging
from dataclasses import dataclass

logger = logging.getLogger(__name__)


# ── Output dataclass ──────────────────────────────────────────────────────────

@dataclass
class ValidationResult:
    """Result of the three-stage validation gate."""
    passed: bool
    failure_reason: str | None = None
    failure_stage: str | None = None   # "SYNTAX" | "ALLOWLIST" | "SCHEMA_DIFF" | None


# ── Syntax check ──────────────────────────────────────────────────────────────

def check_syntax(sql: str) -> ValidationResult:
    """Parse *sql* with pglast and return a ValidationResult.

    Rejects:
      - Empty or whitespace-only strings.
      - Strings that pglast cannot parse (malformed SQL).
      - More than one statement ("a; b").

    Args:
        sql: The SQL statement to validate.

    Returns:
        ValidationResult with passed=True on success, or
        passed=False with failure_stage="SYNTAX" on failure.
    """
    if not sql or not sql.strip():
        logger.debug("check_syntax: rejected — empty or whitespace-only input")
        return ValidationResult(
            passed=False,
            failure_reason="SQL is empty or whitespace-only",
            failure_stage="SYNTAX",
        )

    try:
        import re as _re  # noqa: PLC0415
        import pglast     # noqa: PLC0415

        # pglast is a PostgreSQL parser — it doesn't understand Python's %s
        # placeholders. Replace %s with $N for parsing purposes only.
        counter = [0]
        def _replace_placeholder(m):
            counter[0] += 1
            return f"${counter[0]}"
        parse_sql = _re.sub(r"%s", _replace_placeholder, sql)

        tree = pglast.parse_sql(parse_sql)
        if not tree:
            return ValidationResult(
                passed=False,
                failure_reason="pglast returned empty parse tree",
                failure_stage="SYNTAX",
            )
        if len(tree) != 1:
            return ValidationResult(
                passed=False,
                failure_reason=f"Expected exactly one SQL statement, found {len(tree)}",
                failure_stage="SYNTAX",
            )
        logger.debug("check_syntax: passed")
        return ValidationResult(passed=True)
    except Exception as exc:
        logger.debug("check_syntax: rejected — %s", exc)
        return ValidationResult(
            passed=False,
            failure_reason=f"SQL parse error: {exc}",
            failure_stage="SYNTAX",
        )


def get_parse_tree(sql: str):
    """Return the pglast parse tree for *sql*, or None on failure.

    Replaces %s placeholders with $N before parsing (pglast is a PG parser,
    not Python's DB-API).
    """
    try:
        import re as _re  # noqa: PLC0415
        import pglast     # noqa: PLC0415
        counter = [0]
        def _repl(m):
            counter[0] += 1
            return f"${counter[0]}"
        parse_sql = _re.sub(r"%s", _repl, sql)
        return pglast.parse_sql(parse_sql)
    except Exception:
        return None

"""
app/healing/loop.py
────────────────────
RAG-informed self-healing retry loop with DLQ routing on exhaustion.

Loop (from AGENT.md ## HealingAgent Node):
  1. Embed execution_error.pg_error_message
  2. Query vector_drift_memory for similar DLQ_RECORD entries (top-3)
  3. Inject RAG examples into PROMPT_SELF_HEAL
  4. LLM returns rewritten INSERT sql
  5. Strip markdown fences
  6. Run syntax + allowlist validation only (no schema_diff for INSERT rewrites)
  7. If validation fails → increment heal_attempts, set last_heal_sql, return
  8. If validation passes → execute via query_runner.py
  9. If execution succeeds → set terminal_status "SUCCESS"
 10. If execution fails → increment heal_attempts, set last_heal_sql, return
 11. If heal_attempts == max_retries → write to dlq_ingestion_failures,
     set terminal_status "DLQ"

DLQ bypass — skip loop entirely, write to DLQ directly:
  - ValidationResult.failure_stage == "ALLOWLIST"
  - PostgreSQL error code 23505 (unique violation)
  - PostgreSQL error code 23503 (foreign key violation)

Rules:
  - Never modify state["payload"].
  - retry_count in DLQ record = actual heal_attempts, not max_retries.
  - rag_context_used in DLQ record = RAG examples retrieved during healing.
  - Only this module writes to dlq_ingestion_failures.
"""

from __future__ import annotations

import json
import logging

from psycopg import AsyncConnection

from app.config import settings
from app.execution.insert_builder import InsertStatement, build_insert
from app.execution.query_runner import InsertExecutionError, execute_insert
from app.inspector.catalog import get_columns
from app.semantic.embeddings import EmbeddingUnavailableError, embed
from app.semantic.vector_store import search_similar
from app.validation.allowlist import check_allowlist
from app.validation.syntax import check_syntax

logger = logging.getLogger(__name__)

# DLQ bypass PostgreSQL error codes.
_DLQ_BYPASS_CODES = frozenset({"23505", "23503"})


# ── DLQ write ─────────────────────────────────────────────────────────────────

async def write_dlq(
    target_table: str,
    payload: dict,
    failure_reason: str,
    pg_error_message: str | None,
    pg_traceback: str | None,
    retry_count: int,
    last_attempted_sql: str | None,
    rag_context_used: list[dict],
    conn: AsyncConnection,
) -> None:
    """Write a failed record to dlq_ingestion_failures.

    Called from this module and from ddl_node's DDL-level dead letter
    (master decision 25) — the DLQ SQL itself lives only here.

    Args:
        target_table:      Intended destination table.
        payload:           Original payload (never modified).
        failure_reason:    TYPE_CONFLICT | VALIDATION_REJECTED |
                           MAX_RETRIES_EXCEEDED | CONSTRAINT_VIOLATION |
                           SHADOW_COLUMN_EXISTS | LLM_CIRCUIT_OPEN |
                           LLM_UNAVAILABLE (the last three from ddl_node)
        pg_error_message:  PostgreSQL error string.
        pg_traceback:      Full traceback.
        retry_count:       Actual heal_attempts made (not max_retries).
        last_attempted_sql: Last INSERT SQL tried.
        rag_context_used:  RAG examples retrieved during healing.
        conn:              Open psycopg3 AsyncConnection.
    """
    try:
        await conn.execute(
            """
            INSERT INTO dlq_ingestion_failures
                (target_table, raw_payload, failure_reason,
                 pg_error_message, pg_traceback, retry_count,
                 last_attempted_sql, rag_context_used)
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
            """,
            (
                target_table,
                json.dumps(payload),
                failure_reason,
                pg_error_message,
                pg_traceback,
                retry_count,
                last_attempted_sql,
                json.dumps(rag_context_used) if rag_context_used else None,
            ),
        )
        logger.info(
            "write_dlq: wrote DLQ record for table=%s reason=%s retries=%d",
            target_table, failure_reason, retry_count,
        )
    except Exception as exc:
        logger.error("write_dlq: failed to write DLQ record: %s", exc)


# ── DLQ bypass check ──────────────────────────────────────────────────────────

def should_bypass_healing(
    execution_error: InsertExecutionError,
    validation_failure_stage: str | None = None,
) -> tuple[bool, str]:
    """Return (should_bypass, failure_reason) for DLQ bypass conditions.

    DLQ bypass conditions (skip retry loop entirely):
      1. validation_failure_stage == "ALLOWLIST"
      2. pg_error_code == "23505"  (unique violation)
      3. pg_error_code == "23503"  (foreign key violation)

    Args:
        execution_error:          The InsertExecutionError to inspect.
        validation_failure_stage: The stage from ValidationResult if available.

    Returns:
        (True, reason_string) if bypass applies, (False, "") otherwise.
    """
    if validation_failure_stage == "ALLOWLIST":
        return True, "VALIDATION_REJECTED"

    code = getattr(execution_error, "pg_error_code", None)
    if code in _DLQ_BYPASS_CODES:
        return True, "CONSTRAINT_VIOLATION"

    return False, ""


# ── RAG retrieval for healing ─────────────────────────────────────────────────

async def _get_healing_rag(
    error_message: str,
    conn: AsyncConnection,
) -> tuple[list[dict], str]:
    """Embed error_message and retrieve top-3 similar DLQ_RECORD entries.

    Returns (rag_examples_as_dicts, model_used).
    Returns ([], "unavailable") if embedding fails.
    """
    try:
        vector, model_used = await embed(error_message)
    except EmbeddingUnavailableError:
        logger.warning("_get_healing_rag: embedding unavailable — proceeding without RAG")
        return [], "unavailable"

    raw = await search_similar(
        embedding=vector,
        record_type_filter="DLQ_RECORD",
        top_k=3,
        db_conn=conn,
    )
    return raw, model_used


# ── Schema snapshot for prompt ────────────────────────────────────────────────

async def _get_schema_snapshot(table_name: str, conn: AsyncConnection) -> list[str]:
    """Return current column descriptors for the LLM prompt."""
    try:
        cols = await get_columns(table_name, conn)
        return [f"{c.column_name}: {c.data_type}" for c in cols]
    except Exception as exc:
        logger.warning("_get_schema_snapshot: failed — %s", exc)
        return []


# ── Main healing loop ─────────────────────────────────────────────────────────

async def run_healing_loop(
    target_table: str,
    payload: dict,
    execution_error: InsertExecutionError,
    heal_attempts: int,
    conn: AsyncConnection,
) -> dict:
    """Run one healing attempt and return updated state fields.

    Does NOT modify payload. Increments heal_attempts on failure.
    On success: sets terminal_status="SUCCESS".
    On exhaustion: writes to DLQ, sets terminal_status="DLQ".

    Args:
        target_table:     Target table name.
        payload:          Original payload — never modified.
        execution_error:  The InsertExecutionError from ExecutionAgent.
        heal_attempts:    Current heal_attempts count (0-indexed).
        conn:             Open psycopg3 AsyncConnection.

    Returns:
        Dict of GraphState fields to merge: heal_attempts, last_heal_sql,
        terminal_status, terminal_reason.
    """
    from app.agent.llm_agent import (  # noqa: PLC0415
        LLMEmptyResponseError,
        LLMUnavailableError,
        generate_self_heal_sql,
    )

    max_retries = settings.self_heal_max_retries
    pg_error = execution_error.pg_error_message or ""
    pg_traceback = execution_error.pg_traceback or ""

    # ── Step 1: Retrieve RAG context ──────────────────────────────────────────
    rag_examples, _model = await _get_healing_rag(pg_error, conn)

    # ── Step 2: Get current schema for prompt ────────────────────────────────
    schema_columns = await _get_schema_snapshot(target_table, conn)

    # ── Step 3: Build the failed SQL from the current insert statement ────────
    # We rebuild it fresh to get a correct baseline for the LLM.
    try:
        current_stmt = await build_insert(target_table, payload, conn)
        failed_sql = current_stmt.sql
    except Exception as exc:
        logger.error("run_healing_loop: build_insert failed — %s", exc)
        failed_sql = f"-- build_insert failed: {exc}"

    # ── Step 4: Call LLM for rewritten INSERT ─────────────────────────────────
    rag_dicts = [
        {"content": r.get("content", ""), "record_type": r.get("record_type", ""),
         "metadata": r.get("metadata", {}), "similarity_score": r.get("similarity_score", 0.0)}
        for r in rag_examples
    ]

    try:
        rewritten_sql = await generate_self_heal_sql(
            table_name=target_table,
            schema_columns=schema_columns,
            failed_sql=failed_sql,
            pg_error_message=pg_error,
            pg_traceback=pg_traceback,
            rag_examples=rag_dicts,
        )
    except (LLMUnavailableError, LLMEmptyResponseError) as exc:
        logger.error("run_healing_loop: LLM failed — %s", exc)
        heal_attempts += 1
        if heal_attempts >= max_retries:
            await write_dlq(
                target_table=target_table,
                payload=payload,
                failure_reason="MAX_RETRIES_EXCEEDED",
                pg_error_message=pg_error,
                pg_traceback=pg_traceback,
                retry_count=heal_attempts,
                last_attempted_sql=failed_sql,
                rag_context_used=rag_dicts,
                conn=conn,
            )
            return {
                "heal_attempts": heal_attempts,
                "last_heal_sql": failed_sql,
                "terminal_status": "DLQ",
                "terminal_reason": f"LLM unavailable after {heal_attempts} attempts",
            }
        return {
            "heal_attempts": heal_attempts,
            "last_heal_sql": failed_sql,
            "terminal_status": None,
            "terminal_reason": None,
        }

    logger.debug("run_healing_loop: LLM rewrote INSERT: %s", rewritten_sql)

    # ── Step 5: Validate rewritten SQL (syntax + allowlist only) ─────────────
    syntax_result = check_syntax(rewritten_sql)
    if not syntax_result.passed:
        logger.warning(
            "run_healing_loop: rewritten SQL failed syntax check — %s",
            syntax_result.failure_reason,
        )
        heal_attempts += 1
        return _maybe_dlq(
            heal_attempts, max_retries, rewritten_sql, rag_dicts,
            target_table, payload, pg_error, pg_traceback,
        )

    allowlist_result = check_allowlist(rewritten_sql)
    if not allowlist_result.passed:
        logger.warning(
            "run_healing_loop: rewritten SQL failed allowlist — %s",
            allowlist_result.failure_reason,
        )
        heal_attempts += 1
        return _maybe_dlq(
            heal_attempts, max_retries, rewritten_sql, rag_dicts,
            target_table, payload, pg_error, pg_traceback,
        )

    # ── Step 6: Execute rewritten INSERT ─────────────────────────────────────
    rewritten_stmt = InsertStatement(
        sql=rewritten_sql,
        bound_values=list(payload.values()),  # LLM should have used correct cols
    )

    # Safer: rebuild bound_values from schema column order to match the LLM SQL.
    try:
        rebuilt_stmt = await _rebuild_statement_from_sql(
            rewritten_sql, target_table, payload, conn
        )
    except Exception:
        rebuilt_stmt = rewritten_stmt

    try:
        inserted_id = await execute_insert(rebuilt_stmt, conn)
        logger.info(
            "run_healing_loop: healing succeeded on attempt %d — id=%s",
            heal_attempts + 1, inserted_id,
        )
        return {
            "heal_attempts": heal_attempts + 1,
            "last_heal_sql": rewritten_sql,
            "terminal_status": "SUCCESS",
            "terminal_reason": f"Healed INSERT succeeded on attempt {heal_attempts + 1}",
        }
    except InsertExecutionError as exc:
        logger.warning(
            "run_healing_loop: healed INSERT failed on attempt %d — %s",
            heal_attempts + 1, exc,
        )
        heal_attempts += 1

    # ── Step 7: Check exhaustion ──────────────────────────────────────────────
    if heal_attempts >= max_retries:
        await write_dlq(
            target_table=target_table,
            payload=payload,
            failure_reason="MAX_RETRIES_EXCEEDED",
            pg_error_message=pg_error,
            pg_traceback=pg_traceback,
            retry_count=heal_attempts,
            last_attempted_sql=rewritten_sql,
            rag_context_used=rag_dicts,
            conn=conn,
        )
        return {
            "heal_attempts": heal_attempts,
            "last_heal_sql": rewritten_sql,
            "terminal_status": "DLQ",
            "terminal_reason": f"Max retries ({max_retries}) exhausted",
        }

    return {
        "heal_attempts": heal_attempts,
        "last_heal_sql": rewritten_sql,
        "terminal_status": None,
        "terminal_reason": None,
    }


# ── Helpers ───────────────────────────────────────────────────────────────────

def _maybe_dlq(
    heal_attempts: int,
    max_retries: int,
    last_sql: str,
    rag_dicts: list[dict],
    target_table: str,
    payload: dict,
    pg_error: str,
    pg_traceback: str,
) -> dict:
    """Return DLQ state if exhausted, else retry state. Sync helper."""
    # Note: DLQ write is async — callers that hit max_retries after a
    # validation failure handle the write separately in healing_node.py.
    if heal_attempts >= max_retries:
        return {
            "heal_attempts": heal_attempts,
            "last_heal_sql": last_sql,
            "terminal_status": "DLQ",
            "terminal_reason": f"Max retries ({max_retries}) exhausted",
            "_pending_dlq": {
                "target_table": target_table,
                "payload": payload,
                "failure_reason": "MAX_RETRIES_EXCEEDED",
                "pg_error_message": pg_error,
                "pg_traceback": pg_traceback,
                "retry_count": heal_attempts,
                "last_attempted_sql": last_sql,
                "rag_context_used": rag_dicts,
            },
        }
    return {
        "heal_attempts": heal_attempts,
        "last_heal_sql": last_sql,
        "terminal_status": None,
        "terminal_reason": None,
    }


async def _rebuild_statement_from_sql(
    sql: str,
    table_name: str,
    payload: dict,
    conn: AsyncConnection,
) -> InsertStatement:
    """Extract column names from the LLM-rewritten INSERT SQL and rebuild
    bound_values in the correct order from the payload.

    Falls back to the raw SQL with payload values if parsing fails.
    """
    try:
        # Extract column list from "INSERT INTO table (col1, col2, ...) VALUES"
        upper = sql.upper()
        paren_start = upper.index("(") + 1
        paren_end = upper.index(")")
        col_str = sql[paren_start:paren_end]
        cols = [c.strip() for c in col_str.split(",")]
        bound = [payload.get(c) for c in cols]
        return InsertStatement(sql=sql, bound_values=bound)
    except Exception:
        # Fallback: rebuild entirely from information_schema
        return await build_insert(table_name, payload, conn)


async def bypass_to_dlq(
    target_table: str,
    payload: dict,
    execution_error: InsertExecutionError,
    failure_reason: str,
    heal_attempts: int,
    rag_context_used: list[dict],
    conn: AsyncConnection,
) -> dict:
    """Write directly to DLQ without attempting healing.

    Used for bypass conditions: ALLOWLIST failure, 23505, 23503.

    Returns updated state fields.
    """
    last_sql = getattr(execution_error, "last_sql", None)

    await write_dlq(
        target_table=target_table,
        payload=payload,
        failure_reason=failure_reason,
        pg_error_message=execution_error.pg_error_message,
        pg_traceback=execution_error.pg_traceback,
        retry_count=heal_attempts,
        last_attempted_sql=last_sql,
        rag_context_used=rag_context_used,
        conn=conn,
    )

    return {
        "heal_attempts": heal_attempts,
        "last_heal_sql": last_sql,
        "terminal_status": "DLQ",
        "terminal_reason": f"DLQ bypass: {failure_reason}",
    }

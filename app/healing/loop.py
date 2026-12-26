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
  6. Run syntax + allowlist validation only (no schema_diff for INSERT rewrites);
     the rewrite must be one plain INSERT into the target table
  7. If validation fails → increment heal_attempts, set last_heal_sql, return
  8. If validation passes → execute via query_runner.py, then read the row back.
     Unless every non-null payload value is in the column of its key, roll the
     row back: a rewrite may not rename, omit, replace or narrow a column.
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
  - A DLQ row is never silently lost (H1).  Each INSERT attempt runs in a
    savepoint (execute_insert), so a failed attempt does not abort the
    connection; write_dlq itself writes inside a savepoint and, if the
    connection is nevertheless already in a failed transaction, writes on a
    fresh pool connection.  If the write still fails: CRITICAL log (table,
    reason, payload hash) and terminal_reason starts with "DLQ_WRITE_FAILED:".
    write_dlq never raises into the graph and is never retried (decision 25).
"""

from __future__ import annotations

import hashlib
import json
import logging
from datetime import date, datetime, time
from decimal import Decimal
from uuid import UUID

import psycopg
from psycopg import AsyncConnection, sql
from psycopg.pq import TransactionStatus
from psycopg.rows import dict_row

from app.config import settings
from app.db.connection import get_connection
from app.execution.insert_builder import InsertStatement, bind_value, build_insert
from app.execution.query_runner import InsertExecutionError, execute_insert
from app.inspector.catalog import get_columns
from app.semantic.embeddings import EmbeddingUnavailableError, embed
from app.semantic.vector_store import search_similar
from app.validation.allowlist import check_insert, insert_columns, insert_returns_id
from app.validation.syntax import check_syntax

logger = logging.getLogger(__name__)

# DLQ bypass PostgreSQL error codes.
_DLQ_BYPASS_CODES = frozenset({"23505", "23503"})


# ── DLQ write ─────────────────────────────────────────────────────────────────

# terminal_reason prefix when the DLQ row itself could not be written.
# terminal_status stays "DLQ" so every router still handles the run.
DLQ_WRITE_FAILED_PREFIX = "DLQ_WRITE_FAILED: "

_DLQ_INSERT_SQL = """
    INSERT INTO dlq_ingestion_failures
        (target_table, raw_payload, failure_reason,
         pg_error_message, pg_traceback, retry_count,
         last_attempted_sql, rag_context_used)
    VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
"""


def dlq_terminal_reason(reason: str, written: bool) -> str:
    """Return *reason*, prefixed with ``DLQ_WRITE_FAILED:`` if the DLQ row was not written."""
    return reason if written else f"{DLQ_WRITE_FAILED_PREFIX}{reason}"


def _payload_hash(payload: dict) -> str:
    """SHA-256 of the payload, for logs that must never carry payload values."""
    try:
        return hashlib.sha256(
            json.dumps(payload, sort_keys=True, default=str).encode()
        ).hexdigest()
    except Exception:  # noqa: BLE001 — the hash is only a log aid
        return "unhashable"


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
) -> bool:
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

    Returns:
        True if the row was written.  False if it could not be (CRITICAL is
        logged); callers then mark terminal_reason via dlq_terminal_reason().
        Never raises, and is never retried (a write — decision 25).

    Connection handling (H1): the INSERT runs in a savepoint, so a failure
    here cannot poison the caller's transaction.  If *conn* is already in a
    failed transaction (a caller ran a failing statement without a savepoint),
    no statement can run on it, so the row is written on a fresh pool
    connection in its own transaction instead.
    """
    try:
        params = (
            target_table,
            json.dumps(payload),
            failure_reason,
            pg_error_message,
            pg_traceback,
            retry_count,
            last_attempted_sql,
            json.dumps(rag_context_used) if rag_context_used else None,
        )
        if conn.info.transaction_status == TransactionStatus.INERROR:
            logger.warning(
                "write_dlq: connection is in a failed transaction — writing the "
                "DLQ row for table=%s on a fresh connection", target_table,
            )
            async with get_connection() as fresh:
                await fresh.execute(_DLQ_INSERT_SQL, params)
        else:
            async with conn.transaction():
                await conn.execute(_DLQ_INSERT_SQL, params)
        logger.info(
            "write_dlq: wrote DLQ record for table=%s reason=%s retries=%d",
            target_table, failure_reason, retry_count,
        )
        return True
    except Exception as exc:  # noqa: BLE001 — must never raise into the graph
        # Never log payload values (nor the driver message, which can echo them):
        # table, reason, a payload hash, and the error class / SQLSTATE only.
        logger.critical(
            "write_dlq: DLQ WRITE FAILED — payload NOT recorded: table=%s reason=%s "
            "payload_sha256=%s error=%s sqlstate=%s",
            target_table, failure_reason, _payload_hash(payload),
            type(exc).__name__, getattr(exc, "sqlstate", None),
        )
        return False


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
            written = await write_dlq(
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
                "terminal_reason": dlq_terminal_reason(
                    f"LLM unavailable after {heal_attempts} attempts", written
                ),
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

    allowlist_result = check_insert(rewritten_sql, target_table)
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

    if not insert_returns_id(rewritten_sql):
        logger.warning("run_healing_loop: rewritten SQL does not end with RETURNING id")
        heal_attempts += 1
        return _maybe_dlq(
            heal_attempts, max_retries, rewritten_sql, rag_dicts,
            target_table, payload, pg_error, pg_traceback,
        )

    # ── Step 6: Execute rewritten INSERT ─────────────────────────────────────
    stmt = await _rebuild_statement_from_sql(rewritten_sql, target_table, payload, conn)

    try:
        inserted_id = await _execute_rewrite(stmt, target_table, payload, conn)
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
        written = await write_dlq(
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
            "terminal_reason": dlq_terminal_reason(
                f"Max retries ({max_retries}) exhausted", written
            ),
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
    """Take the column names from the LLM-rewritten INSERT and rebuild bound_values
    in that order from the payload.

    The names come from the AST, so ``"amount"`` and ``Amount`` both find ``amount``.
    Falls back to a freshly built INSERT if that fails.
    """
    try:
        return InsertStatement(
            sql=sql, bound_values=[bind_value(payload.get(c)) for c in insert_columns(sql)]
        )
    except Exception:
        # Fallback: rebuild entirely from information_schema
        return await build_insert(table_name, payload, conn)


# ── Did the rewrite keep the data? ────────────────────────────────────────────

# Type OID of char(n), which PostgreSQL pads with spaces.
_BPCHAR_OID = 1042

# The spellings PostgreSQL reads as a boolean.
_BOOLEAN_TEXT = {
    True: frozenset({"t", "true", "y", "yes", "on", "1"}),
    False: frozenset({"f", "false", "n", "no", "off", "0"}),
}


async def _execute_rewrite(
    stmt: InsertStatement, table_name: str, payload: dict, conn: AsyncConnection
) -> int:
    """Run a healed INSERT and keep it only if the row holds every payload value.

    The statement is LLM-written.  One that renames, omits, replaces or narrows a column
    is accepted by PostgreSQL and stores NULL or something else, so the row is read back
    inside the same savepoint and rolled back unless each non-null payload value is in
    the column named after its key.

    Raises:
        InsertExecutionError: the INSERT failed, or a value was not stored.
    """
    async with conn.transaction():
        row_id = await execute_insert(stmt, conn)
        lost = await _values_not_stored(table_name, row_id, payload, conn)
        if lost:
            message = (
                "Healed INSERT did not store the payload value of column(s): "
                f"{', '.join(lost)}"
            )
            logger.warning("_execute_rewrite: rolling back id=%s — %s", row_id, message)
            raise InsertExecutionError(message=message, pg_error_message=message)
    return row_id


async def _values_not_stored(
    table_name: str, row_id: int, payload: dict, conn: AsyncConnection
) -> list[str]:
    """The payload keys whose non-null value row *row_id* does not hold."""
    expected = {key: value for key, value in payload.items() if value is not None}
    query = sql.SQL("SELECT * FROM {} WHERE id = %s").format(
        sql.Identifier("public", table_name)
    )
    try:
        async with conn.cursor(row_factory=dict_row) as cur:
            await cur.execute(query, (row_id,))
            rows = await cur.fetchall()
            padded = {c.name for c in cur.description if c.type_code == _BPCHAR_OID}
    except psycopg.Error as exc:
        message = f"Could not read the healed row back: {type(exc).__name__}"
        raise InsertExecutionError(message=message, pg_error_message=message) from exc

    if len(rows) != 1:                      # cannot tell which row is ours
        return sorted(expected)
    stored = {
        key: value.rstrip(" ") if key in padded and value is not None else value
        for key, value in rows[0].items()
    }
    return sorted(k for k, v in expected.items() if not _same_value(v, stored.get(k)))


def _same_value(sent: object, stored: object) -> bool:
    """True if the column value *stored* is the JSON value *sent*, with nothing lost.

    The column may have another type (a string cast to a number or a timestamp), so
    *sent* is read as that type.  Anything that cannot be shown equal is not equal.
    """
    if stored is None:
        return False
    try:
        if isinstance(sent, (dict, list)):
            return _same_json(sent, json.loads(stored) if isinstance(stored, str) else stored)
        if isinstance(sent, bool):
            if isinstance(stored, str):
                return stored.lower() in _BOOLEAN_TEXT[sent]
            return stored == sent
        if isinstance(sent, (int, float)):
            if isinstance(stored, datetime):        # to_timestamp(epoch seconds)
                return stored.tzinfo is not None and stored.timestamp() == sent
            if isinstance(stored, str):
                stored = Decimal(stored)
            return _same_number(sent, stored)
        return _same_as_text(str(sent), stored)
    except (ValueError, TypeError, ArithmeticError):
        return False


def _same_as_text(sent: str, stored: object) -> bool:
    """``_same_value`` for a payload string."""
    text = sent.strip()
    if isinstance(stored, str):
        return stored == sent
    if isinstance(stored, bool):
        return text.lower() in _BOOLEAN_TEXT[stored]
    if isinstance(stored, (int, float, Decimal)):
        return _same_number(Decimal(text), stored)
    if isinstance(stored, datetime):
        parsed = datetime.fromisoformat(text)
        if stored.tzinfo is None:           # the column drops the offset: only UTC is safe
            if parsed.utcoffset():
                return False
            return parsed.replace(tzinfo=None) == stored
        return parsed.replace(tzinfo=parsed.tzinfo or stored.tzinfo) == stored
    if isinstance(stored, date):
        return date.fromisoformat(text) == stored       # rejects a time of day
    if isinstance(stored, time):
        return time.fromisoformat(text) == stored
    if isinstance(stored, UUID):
        return UUID(text) == stored
    if isinstance(stored, (dict, list)):
        return _same_json(json.loads(sent), stored)
    return str(stored) == sent


def _same_number(sent: object, stored: object) -> bool:
    """Exact equality: ``repr`` keeps every digit of a float."""
    a, b = (
        Decimal(repr(n)) if isinstance(n, float) else Decimal(n) for n in (sent, stored)
    )
    return a == b or (a.is_nan() and b.is_nan())


def _same_json(sent: object, stored: object) -> bool:
    """``==`` for JSON values, except that ``true`` is not ``1``."""
    if isinstance(sent, dict):
        return (
            isinstance(stored, dict) and sent.keys() == stored.keys()
            and all(_same_json(v, stored[k]) for k, v in sent.items())
        )
    if isinstance(sent, list):
        return (
            isinstance(stored, list) and len(sent) == len(stored)
            and all(map(_same_json, sent, stored))
        )
    if isinstance(sent, bool) or isinstance(stored, bool):
        return sent is stored
    if isinstance(sent, (int, float)) and isinstance(stored, (int, float)):
        return _same_number(sent, stored)
    return sent == stored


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

    written = await write_dlq(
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
        "terminal_reason": dlq_terminal_reason(f"DLQ bypass: {failure_reason}", written),
    }

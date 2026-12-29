"""
app/agent/llm_agent.py
───────────────────────
LLM orchestration — Groq primary, Gemini Flash fallback.

Rules (docs/architecture/guide.md § LLM Integration Rules):
- All LLM calls of the ingestion pipeline are made here (the dashboard's Analysis
  endpoint calls Gemini itself).
- Does NOT import rule_engine.py.
- Provider failover:
    1. Groq (qwen/qwen3.8-27b)
    2. On failure → wait 2s → retry once on Groq
    3. On second Groq failure → Gemini Flash
    4. On Gemini failure → raise LLMUnavailableError
- Strip ```sql and ``` fences, and backticks around the answer, before returning.
- Empty output after stripping → raise LLMEmptyResponseError.
- Never return LLM output directly to a DB operation — always through ValidationAgent.
- Token limits: max input 2048, max output 512.
- If schema + payload + RAG context exceeds input limit →
    truncate payload to keys only, truncate RAG to top-3.

Circuit breakers (plan.md § Layer 7, app/resilience/circuit_breaker.py):
- Groq calls run inside the ``groq`` breaker, Gemini calls inside
  ``gemini_llm``.  ``_call_groq`` keeps its own 2-attempt loop; one logical
  Groq call (both attempts) counts as at most one breaker failure.
- Groq circuit OPEN → straight to the Gemini fallback (no Groq call).
- No output from either provider AND at least one was skipped because its
  circuit was OPEN → ``LLMCircuitOpenError`` (a subclass of
  ``LLMUnavailableError``); ddl_node DLQs with ``terminal_reason`` starting
  ``LLM_CIRCUIT_OPEN``.  Both providers attempted and failed → plain
  ``LLMUnavailableError`` (unchanged).
- Applies to all three call types, self-heal included.
- No retry decorator on LLM generation — the breaker covers it.
- Empty GROQ_API_KEY / GEMINI_API_KEY → that provider call raises
  LLMMissingKeyError (an LLMUnavailableError) immediately: no SDK client, no
  network.  It counts as a breaker failure; warned once per process.

Call types:
  - Nested DDL    : PROMPT_NESTED_DDL   (NEW_NESTED drift)
  - Conflict DDL  : PROMPT_TYPE_CONFLICT (TYPE_CONFLICT drift)
  - Self-heal     : PROMPT_SELF_HEAL    (InsertExecutionError in HealingAgent)
"""

from __future__ import annotations

import asyncio
import logging
import re
import time
from collections.abc import Awaitable, Callable

from app.agent.prompts import PROMPT_NESTED_DDL, PROMPT_SELF_HEAL, PROMPT_TYPE_CONFLICT
from app.config import settings
from app.inspector.drift import DriftItem, DriftType
from app.observability import metrics
from app.resilience.api_keys import api_key_missing
from app.resilience.circuit_breaker import CircuitOpenError, breaker

logger = logging.getLogger(__name__)

# ── Custom error types ────────────────────────────────────────────────────────

class LLMUnavailableError(Exception):
    """Raised when all LLM providers fail."""
    def __init__(self, message: str, pg_error_message: str | None = None,
                 pg_traceback: str | None = None):
        super().__init__(message)
        self.message = message
        self.pg_error_message = pg_error_message
        self.pg_traceback = pg_traceback


class LLMMissingKeyError(LLMUnavailableError):
    """Raised (before any SDK/network use) when a provider's API key is empty."""


class LLMCircuitOpenError(LLMUnavailableError):
    """Raised when no provider produced output and at least one provider was
    skipped because its circuit breaker is OPEN.

    ``open_providers`` lists the breakers that were OPEN (e.g. ["groq", "gemini_llm"]).
    """
    def __init__(self, message: str, open_providers: list[str] | None = None,
                 pg_error_message: str | None = None, pg_traceback: str | None = None):
        super().__init__(message, pg_error_message, pg_traceback)
        self.open_providers = list(open_providers or [])


class LLMEmptyResponseError(Exception):
    """Raised when an LLM returns empty output after stripping fences."""
    def __init__(self, message: str, pg_error_message: str | None = None,
                 pg_traceback: str | None = None):
        super().__init__(message)
        self.message = message
        self.pg_error_message = pg_error_message
        self.pg_traceback = pg_traceback


# ── Output cleaning ───────────────────────────────────────────────────────────

_FENCE_RE = re.compile(r"```(?:sql)?\s*", re.IGNORECASE)


def _strip_fences(text: str) -> str:
    """Remove markdown code fences, backticks around the answer, and whitespace."""
    return _FENCE_RE.sub("", text).strip("` \t\r\n")


# ── Token budget helpers ──────────────────────────────────────────────────────

def _rag_to_string(rag_examples: list[dict], max_examples: int = 5) -> str:
    """Serialise RAG examples into the prompt string."""
    examples = rag_examples[:max_examples]
    if not examples:
        return ""
    lines = []
    for i, ex in enumerate(examples, 1):
        score = ex.get("similarity_score", 0.0)
        lines.append(f"{i}. [{ex.get('record_type', '')} sim={score:.2f}] {ex.get('content', '')}")
    return "\n".join(lines)


def _schema_snapshot(schema_columns: list[str]) -> str:
    """Join column descriptors into a single string for prompt injection."""
    return ", ".join(schema_columns) if schema_columns else "(empty)"


def _estimate_tokens(text: str) -> int:
    """Rough token estimate: ~4 chars per token."""
    return len(text) // 4


def _budget_rag(prompt_base: str, rag_examples: list[dict]) -> list[dict]:
    """Reduce RAG examples to fit within LLM_MAX_INPUT_TOKENS budget."""
    max_tokens = settings.llm_max_input_tokens
    base_tokens = _estimate_tokens(prompt_base)
    remaining = max_tokens - base_tokens

    # Try top-5 first, then top-3
    for limit in (5, 3, 1, 0):
        subset = rag_examples[:limit]
        rag_str = _rag_to_string(subset)
        if _estimate_tokens(rag_str) <= remaining:
            return subset
    return []


# ── Groq call ─────────────────────────────────────────────────────────────────

async def _call_groq(prompt: str) -> str:
    """Call Groq qwen/qwen3.8-27b and return stripped text output.

    Retries once after 2s on any failure before raising.
    Empty GROQ_API_KEY → LLMMissingKeyError, before the SDK is touched.
    """
    if api_key_missing("groq", settings.groq_api_key, "GROQ_API_KEY"):
        raise LLMMissingKeyError("GROQ_API_KEY is empty — Groq not called")

    from groq import Groq, RateLimitError  # noqa: PLC0415

    loop = asyncio.get_event_loop()
    client = Groq(api_key=settings.groq_api_key, timeout=settings.llm_timeout_s)

    def _run() -> str:
        response = client.chat.completions.create(
            model="qwen/qwen3.8-27b",
            messages=[{"role": "user", "content": prompt}],
            max_tokens=settings.llm_max_output_tokens,
            temperature=0,
        )
        return response.choices[0].message.content or ""

    for attempt in range(2):
        try:
            raw = await loop.run_in_executor(None, _run)
            return raw
        except RateLimitError as exc:
            if attempt == 0:
                logger.warning("_call_groq: rate limited — waiting 2s before retry")
                await asyncio.sleep(2)
            else:
                raise exc
        except Exception as exc:
            if attempt == 0:
                logger.warning("_call_groq: attempt %d failed (%s) — retrying", attempt + 1, exc)
                await asyncio.sleep(2)
            else:
                raise exc

    raise LLMUnavailableError("Groq failed after 2 attempts")


# ── Gemini call ───────────────────────────────────────────────────────────────

async def _call_gemini(prompt: str) -> str:
    """Call Gemini Flash and return stripped text output.

    Empty GEMINI_API_KEY → LLMMissingKeyError, before the SDK is touched.
    """
    if api_key_missing("gemini_llm", settings.gemini_api_key, "GEMINI_API_KEY"):
        raise LLMMissingKeyError("GEMINI_API_KEY is empty — Gemini not called")

    import google.generativeai as genai  # noqa: PLC0415
    from google.api_core import exceptions as gexc  # noqa: PLC0415
    from google.api_core.retry import Retry, if_exception_type  # noqa: PLC0415

    genai.configure(api_key=settings.gemini_api_key)
    loop = asyncio.get_event_loop()

    def _run() -> str:
        model = genai.GenerativeModel("gemini-3.5-flash")
        response = model.generate_content(
            prompt,
            generation_config=genai.types.GenerationConfig(
                max_output_tokens=settings.llm_max_output_tokens,
                temperature=0,
            ),
            # As the SDK does by default, but not for 10 minutes: the thread would go on
            # retrying, and using up the quota, long after _within_limit has given up.
            request_options={
                "timeout": settings.llm_timeout_s,
                "retry": Retry(predicate=if_exception_type(gexc.ServiceUnavailable),
                               initial=1.0, maximum=10.0, multiplier=1.3,
                               timeout=settings.llm_timeout_s),
            },
        )
        return response.text or ""

    return await loop.run_in_executor(None, _run)


# ── Core invocation ───────────────────────────────────────────────────────────

async def _within_limit(call: Callable[[str], Awaitable[str]], prompt: str) -> str:
    """``await call(prompt)`` for at most ``llm_timeout_s``.

    A provider that never answers would otherwise block the worker, and every table
    assigned to it, and its breaker would not see a failure.
    """
    try:
        return await asyncio.wait_for(call(prompt), settings.llm_timeout_s)
    except asyncio.TimeoutError as exc:
        raise TimeoutError(
            str(exc) or f"no answer within {settings.llm_timeout_s:g} s") from exc


async def _invoke_llm(prompt: str, call_type: str = "other") -> str:
    """Invoke LLM with Groq → Gemini fallover. Returns cleaned SQL string.

    Each provider call runs inside its circuit breaker.  An empty response is
    a provider *success* for the breaker (it answered) and still raises
    LLMEmptyResponseError, as before.
    """
    open_providers: list[str] = []

    # ── Groq ──────────────────────────────────────────────────────────────────
    try:
        async with breaker("groq"):
            with metrics.llm_call("groq", call_type, missing_key=(LLMMissingKeyError,)) as call:
                raw = await _within_limit(_call_groq, prompt)
                call.outcome = "success" if _strip_fences(raw) else "empty"
    except CircuitOpenError:
        metrics.record_llm("groq", call_type, "circuit_open")
        open_providers.append("groq")
        logger.warning("_invoke_llm: groq circuit OPEN — going straight to Gemini fallback")
    except Exception as groq_exc:
        # Missing key was already warned once by api_key_missing().
        (logger.debug if isinstance(groq_exc, LLMMissingKeyError) else logger.warning)(
            "_invoke_llm: Groq failed (%s) — trying Gemini", groq_exc
        )
    else:
        cleaned = _strip_fences(raw)
        if not cleaned:
            raise LLMEmptyResponseError("Groq returned empty output after stripping fences")
        logger.debug("_invoke_llm: Groq success")
        return cleaned

    # ── Gemini fallback ───────────────────────────────────────────────────────
    try:
        async with breaker("gemini_llm"):
            with metrics.llm_call(
                    "gemini_llm", call_type, missing_key=(LLMMissingKeyError,)) as call:
                raw = await _within_limit(_call_gemini, prompt)
                call.outcome = "success" if _strip_fences(raw) else "empty"
    except CircuitOpenError:
        metrics.record_llm("gemini_llm", call_type, "circuit_open")
        open_providers.append("gemini_llm")
        logger.error("_invoke_llm: gemini_llm circuit OPEN — no LLM provider available")
        raise LLMCircuitOpenError(
            f"circuit OPEN for {', '.join(open_providers)}"
            + ("" if "groq" in open_providers else "; Groq failed (see logs)"),
            open_providers=open_providers,
        )
    except Exception as gemini_exc:
        (logger.debug if isinstance(gemini_exc, LLMMissingKeyError) else logger.error)(
            "_invoke_llm: Gemini also failed (%s)", gemini_exc
        )
        if open_providers:
            raise LLMCircuitOpenError(
                f"circuit OPEN for {', '.join(open_providers)}; Gemini failed: {gemini_exc}",
                open_providers=open_providers,
            )
        raise LLMUnavailableError(
            f"Both Groq and Gemini failed. Groq: see logs. Gemini: {gemini_exc}"
        )

    cleaned = _strip_fences(raw)
    if not cleaned:
        raise LLMEmptyResponseError("Gemini returned empty output after stripping fences")
    logger.debug("_invoke_llm: Gemini fallback success")
    return cleaned


# ── Public call types ─────────────────────────────────────────────────────────

async def generate_nested_ddl(
    table_name: str,
    item: DriftItem,
    schema_columns: list[str],
    rag_examples: list[dict],
) -> str:
    """Call LLM to generate DDL for a NEW_NESTED drift item.

    Args:
        table_name:     Target table name.
        item:           DriftItem with drift_type == NEW_NESTED.
        schema_columns: Current column descriptors for the table.
        rag_examples:   RAG examples from SemanticContext.rag_examples (as dicts).

    Returns:
        Cleaned DDL string (no fences, no trailing semicolon).

    Raises:
        LLMUnavailableError, LLMEmptyResponseError
    """
    value_sample = (item.value_sample or "")[:200]
    schema_snapshot = _schema_snapshot(schema_columns)

    # Build base prompt without RAG to estimate token budget.
    base = PROMPT_NESTED_DDL.format(
        table_name=table_name,
        column_name=item.column_name,
        value_sample=value_sample,
        schema_snapshot=schema_snapshot,
        rag_examples="",
    )
    budgeted = _budget_rag(base, rag_examples)
    rag_str = _rag_to_string(budgeted)

    prompt = PROMPT_NESTED_DDL.format(
        table_name=table_name,
        column_name=item.column_name,
        value_sample=value_sample,
        schema_snapshot=schema_snapshot,
        rag_examples=rag_str,
    )
    logger.info(
        "generate_nested_ddl: table=%s col=%s rag_count=%d",
        table_name, item.column_name, len(budgeted),
    )
    return await _invoke_llm(prompt, call_type="nested_ddl")


async def generate_conflict_ddl(
    table_name: str,
    item: DriftItem,
    schema_columns: list[str],
    rag_examples: list[dict],
) -> str:
    """Call LLM to propose a resolution for a TYPE_CONFLICT drift item.

    Args:
        table_name:     Target table name.
        item:           DriftItem with drift_type == TYPE_CONFLICT.
        schema_columns: Current column descriptors for the table.
        rag_examples:   RAG examples from SemanticContext.rag_examples (as dicts).

    Returns:
        Cleaned DDL string.

    Raises:
        LLMUnavailableError, LLMEmptyResponseError
    """
    value_sample = (item.value_sample or "")[:200]
    schema_snapshot = _schema_snapshot(schema_columns)

    base = PROMPT_TYPE_CONFLICT.format(
        table_name=table_name,
        column_name=item.column_name,
        existing_type=item.existing_pg_type or "unknown",
        incoming_type=item.inferred_pg_type or "unknown",
        value_sample=value_sample,
        schema_snapshot=schema_snapshot,
        rag_examples="",
    )
    budgeted = _budget_rag(base, rag_examples)
    rag_str = _rag_to_string(budgeted)

    prompt = PROMPT_TYPE_CONFLICT.format(
        table_name=table_name,
        column_name=item.column_name,
        existing_type=item.existing_pg_type or "unknown",
        incoming_type=item.inferred_pg_type or "unknown",
        value_sample=value_sample,
        schema_snapshot=schema_snapshot,
        rag_examples=rag_str,
    )
    logger.info(
        "generate_conflict_ddl: table=%s col=%s existing=%s incoming=%s rag_count=%d",
        table_name, item.column_name,
        item.existing_pg_type, item.inferred_pg_type, len(budgeted),
    )
    return await _invoke_llm(prompt, call_type="type_conflict")


async def generate_self_heal_sql(
    table_name: str,
    schema_columns: list[str],
    failed_sql: str,
    pg_error_message: str,
    pg_traceback: str,
    rag_examples: list[dict],
) -> str:
    """Call LLM to rewrite a failed INSERT for HealingAgent.

    Args:
        table_name:       Target table name.
        schema_columns:   Current column descriptors for the table.
        failed_sql:       The INSERT statement that failed.
        pg_error_message: PostgreSQL error message.
        pg_traceback:     Full traceback string.
        rag_examples:     Similar DLQ records from vector_drift_memory.

    Returns:
        Cleaned INSERT SQL string.

    Raises:
        LLMUnavailableError, LLMEmptyResponseError
    """
    schema_snapshot = _schema_snapshot(schema_columns)

    base = PROMPT_SELF_HEAL.format(
        table_name=table_name,
        schema_snapshot=schema_snapshot,
        failed_sql=failed_sql,
        pg_error_message=pg_error_message,
        pg_traceback=pg_traceback,
        rag_examples="",
    )
    budgeted = _budget_rag(base, rag_examples)
    rag_str = _rag_to_string(budgeted)

    prompt = PROMPT_SELF_HEAL.format(
        table_name=table_name,
        schema_snapshot=schema_snapshot,
        failed_sql=failed_sql,
        pg_error_message=pg_error_message,
        pg_traceback=pg_traceback,
        rag_examples=rag_str,
    )
    logger.info(
        "generate_self_heal_sql: table=%s rag_count=%d", table_name, len(budgeted)
    )
    return await _invoke_llm(prompt, call_type="self_heal")

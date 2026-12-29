"""
app/semantic/embeddings.py
───────────────────────────
Embedding generation using Gemini gemini-embedding-001 (primary and only provider).

Public interface (docs/architecture/guide.md § Semantic Layer Contracts):

    async def embed(text: str) -> tuple[list[float], str]:
        # Returns (embedding_vector, model_used)
        # model_used: "gemini"
        # Vector is always length 768

Provider order:
  1. Gemini gemini-embedding-001 (768 dimensions)
  2. On API failure → raise EmbeddingUnavailableError

Resilience (plan.md § Layer 7):
  - Every call goes through the ``gemini_embedding`` circuit breaker.  Inside
    it, the API call is retried on transient errors (connection, timeout, 5xx)
    with exponential backoff + full jitter, so one logical ``embed()`` counts as
    at most ONE breaker failure.  4xx (auth, bad request, 429) is not retried.
  - Circuit OPEN → ``EmbeddingCircuitOpenError`` (a subclass of
    ``EmbeddingUnavailableError``) without calling the API.  Callers that
    already handle ``EmbeddingUnavailableError`` keep working; the semantic
    layer reports ``embedding_model_used="circuit_open"`` for it.
  - Empty GEMINI_API_KEY → ``EmbeddingMissingKeyError`` (an
    ``EmbeddingUnavailableError``) immediately: no SDK call, no network, no
    retry; counts as a breaker failure; warned once per process.

Rules:
- Never mix embedding dimensions in the same pgvector index query.
- Caller passes model_used through to MemoryAgent for storage in metadata.
- Only this module calls the embedding API — no other module does so.
"""

from __future__ import annotations

import asyncio
import logging

from app.config import settings
from app.observability import metrics
from app.resilience.api_keys import api_key_missing
from app.resilience.circuit_breaker import CircuitOpenError, breaker
from app.resilience.retry import retry

logger = logging.getLogger(__name__)

_EMBEDDING_DIM = 768


# ── Custom errors ─────────────────────────────────────────────────────────────

class EmbeddingUnavailableError(Exception):
    """Raised when Gemini fails to produce an embedding."""

    def __init__(self, message: str, pg_error_message: str | None = None,
                 pg_traceback: str | None = None):
        super().__init__(message)
        self.message = message
        self.pg_error_message = pg_error_message
        self.pg_traceback = pg_traceback


class EmbeddingCircuitOpenError(EmbeddingUnavailableError):
    """Raised when the ``gemini_embedding`` circuit is OPEN — no API call made."""


class EmbeddingMissingKeyError(EmbeddingUnavailableError):
    """Raised (before any SDK/network use) when GEMINI_API_KEY is empty."""


# ── Transient errors (retried inside the breaker) ─────────────────────────────

def _transient_embedding_errors() -> tuple[type[BaseException], ...]:
    errors: list[type[BaseException]] = [ConnectionError, TimeoutError]
    try:
        from google.api_core import exceptions as gexc  # noqa: PLC0415
    except ImportError:  # pragma: no cover — google-generativeai depends on it
        return tuple(errors)
    # ServerError = every 5xx (incl. 503 ServiceUnavailable, 504 DeadlineExceeded).
    errors.append(gexc.ServerError)
    return tuple(errors)


TRANSIENT_EMBEDDING_ERRORS = _transient_embedding_errors()


# ── Gemini embedding ──────────────────────────────────────────────────────────

@retry(retry_on=TRANSIENT_EMBEDDING_ERRORS, name="gemini.embed_content")
async def _embed_gemini(text: str) -> list[float]:
    """Call Gemini gemini-embedding-001 and return a 768-dim vector.

    Raises Exception on any API error; EmbeddingMissingKeyError (not retried)
    when GEMINI_API_KEY is empty.
    """
    if api_key_missing("gemini_embedding", settings.gemini_api_key, "GEMINI_API_KEY"):
        raise EmbeddingMissingKeyError("GEMINI_API_KEY is empty — Gemini embedding not called")

    import google.generativeai as genai  # noqa: PLC0415

    genai.configure(api_key=settings.gemini_api_key)

    # Run the blocking SDK call in a thread pool to keep the event loop free.
    loop = asyncio.get_event_loop()
    result = await loop.run_in_executor(
        None,
        lambda: genai.embed_content(
            model="models/gemini-embedding-001",
            content=text,
            task_type="RETRIEVAL_DOCUMENT",
            output_dimensionality=768,
            # No retry in the SDK: @retry above does that.
            request_options={"timeout": settings.embedding_timeout_s, "retry": None},
        ),
    )
    vector: list[float] = result["embedding"]
    if len(vector) != _EMBEDDING_DIM:
        raise ValueError(
            f"Gemini returned {len(vector)}-dim vector; expected {_EMBEDDING_DIM}"
        )
    return vector


# ── Public interface ──────────────────────────────────────────────────────────

async def embed(text: str) -> tuple[list[float], str]:
    """Embed *text* and return (vector, model_used).

    Uses Gemini gemini-embedding-001 exclusively. Raises EmbeddingUnavailableError
    if the API call fails.

    The returned vector is always exactly settings.embedding_dimension (768) floats.

    Args:
        text: The text string to embed.

    Returns:
        Tuple of (embedding_vector, model_used_label).

    Raises:
        EmbeddingCircuitOpenError:  The gemini_embedding circuit is OPEN.
        EmbeddingUnavailableError:  If Gemini API call fails.
    """
    try:
        async with breaker("gemini_embedding"):
            with metrics.llm_call("gemini_embedding", "embedding",
                                  missing_key=(EmbeddingMissingKeyError,)):
                vector = await _embed_gemini(text)
        logger.debug("embed: used Gemini (dim=%d)", len(vector))
        return vector, "gemini"
    except CircuitOpenError as open_err:
        metrics.record_llm("gemini_embedding", "embedding", "circuit_open")
        logger.warning("embed: gemini_embedding circuit OPEN — embedding skipped")
        raise EmbeddingCircuitOpenError(
            f"Gemini embedding skipped: {open_err}"
        ) from open_err
    except EmbeddingMissingKeyError as missing:
        logger.debug("embed: %s", missing)  # warned once by api_key_missing()
        raise
    except Exception as gemini_err:
        logger.error("embed: Gemini failed (%s)", gemini_err)
        raise EmbeddingUnavailableError(
            f"Gemini embedding failed: {gemini_err}"
        ) from gemini_err

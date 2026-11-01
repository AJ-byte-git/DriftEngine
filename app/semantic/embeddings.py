"""
app/semantic/embeddings.py
───────────────────────────
Embedding generation using Gemini text-embedding-004 (primary and only provider).

Public interface (from AGENT.md ## Semantic Layer Contracts):

    async def embed(text: str) -> tuple[list[float], str]:
        # Returns (embedding_vector, model_used)
        # model_used: "gemini"
        # Vector is always length 768

Provider order:
  1. Gemini text-embedding-004 (768 dimensions)
  2. On API failure → raise EmbeddingUnavailableError

Rules:
- Never mix embedding dimensions in the same pgvector index query.
- Caller passes model_used through to MemoryAgent for storage in metadata.
- Only this module calls the embedding API — no other module does so.
"""

from __future__ import annotations

import asyncio
import logging

from app.config import settings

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


# ── Gemini embedding ──────────────────────────────────────────────────────────

async def _embed_gemini(text: str) -> list[float]:
    """Call Gemini text-embedding-004 and return a 768-dim vector.

    Raises Exception on any API error.
    """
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

    Uses Gemini text-embedding-004 exclusively. Raises EmbeddingUnavailableError
    if the API call fails.

    The returned vector is always exactly settings.embedding_dimension (768) floats.

    Args:
        text: The text string to embed.

    Returns:
        Tuple of (embedding_vector, model_used_label).

    Raises:
        EmbeddingUnavailableError: If Gemini API call fails.
    """
    try:
        vector = await _embed_gemini(text)
        logger.debug("embed: used Gemini (dim=%d)", len(vector))
        return vector, "gemini"
    except Exception as gemini_err:
        logger.error("embed: Gemini failed (%s)", gemini_err)
        raise EmbeddingUnavailableError(
            f"Gemini embedding failed: {gemini_err}"
        ) from gemini_err

"""
app/config.py
─────────────
Centralised configuration via pydantic-settings.
All modules read settings from the singleton `settings` object — never from
os.environ directly and never with hardcoded values.
"""

from functools import lru_cache

from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    """Loads every required environment variable from the process environment
    or a .env file in the working directory."""

    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        case_sensitive=False,
        extra="ignore",
    )

    # ── PostgreSQL ────────────────────────────────────────────────────────────
    # Full async DSN for psycopg3.  Example:
    #   postgresql+psycopg://user:pass@localhost:5432/etl_db
    postgres_dsn: str

    # ── LLM API Keys ─────────────────────────────────────────────────────────
    groq_api_key: str
    gemini_api_key: str

    # ── Inspector ─────────────────────────────────────────────────────────────
    stale_column_threshold: int = 100

    # ── LLM Token Limits ──────────────────────────────────────────────────────
    llm_max_input_tokens: int = 2048
    llm_max_output_tokens: int = 512

    # ── Self-Healing ──────────────────────────────────────────────────────────
    self_heal_max_retries: int = 3

    # ── Embeddings ────────────────────────────────────────────────────────────
    # Fixed at 768 — must match the vector(768) column definition in pgvector.
    # Do not change without migrating the index and all stored embeddings.
    embedding_dimension: int = 768

    # ── RAG Retrieval ─────────────────────────────────────────────────────────
    rag_top_k: int = 5

    # ── Semantic Graph ────────────────────────────────────────────────────────
    semantic_graph_confidence_threshold: float = 0.7


@lru_cache(maxsize=1)
def get_settings() -> Settings:
    """Return the cached singleton Settings instance.

    Using lru_cache means the .env file is parsed exactly once per process
    lifetime, matching pydantic-settings best practice.
    """
    return Settings()


# Module-level convenience alias used throughout the codebase:
#   from app.config import settings
settings: Settings = get_settings()

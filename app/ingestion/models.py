"""
app/ingestion/models.py
───────────────────────
The normalized shape every adapter produces and the gateway/graph consume.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any


@dataclass(frozen=True)
class NormalizedPayload:
    """``{payload, target_table, source_id}`` — what enters the gateway layer."""

    target_table: str
    payload: dict[str, Any]
    source_id: str

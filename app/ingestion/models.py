"""
app/ingestion/models.py
───────────────────────
The normalized shape every adapter produces and the gateway/graph consume.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any


class InexactNumber:
    """Stands for a JSON number that a float would change: 0.1234567890123456789, 1e400,
    NaN.  The parser leaves it in the body, and whoever knows the key refuses it."""


@dataclass(frozen=True)
class NormalizedPayload:
    """``{payload, target_table, source_id}`` — what enters the gateway layer."""

    target_table: str
    payload: dict[str, Any]
    source_id: str

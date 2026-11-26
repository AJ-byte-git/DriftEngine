"""
app/ingestion/adapters/base_adapter.py
──────────────────────────────────────
Abstract interface every source adapter implements
(docs/extended-features/plan.md § Layer 1).
"""

from __future__ import annotations

from abc import ABC, abstractmethod

from app.ingestion.models import NormalizedPayload


class SourceAdapter(ABC):
    """Turns one source system's raw HTTP body into a ``NormalizedPayload``.

    An adapter only *shapes* the body.  It does not validate the table name or
    the payload contents — ``schema_normalizer.validate`` does that for every
    adapter alike.
    """

    @abstractmethod
    def normalize(self, raw_body: bytes) -> NormalizedPayload:
        """Parse *raw_body* and return the normalized payload.

        Raises:
            MalformedBodyError:         the body is not valid JSON (HTTP 400).
            PayloadValidationError:     the body has the wrong overall shape (422).
            AdapterNotImplementedError: the adapter is an interface stub (501).
        """

"""
app/ingestion/errors.py
───────────────────────
Errors raised by the ingestion layer.  Each carries the HTTP status code the
``/ingest`` route turns it into, so the route has one ``except IngestionError``.
"""

from __future__ import annotations


class IngestionError(Exception):
    """Base class: ``status_code`` + a client-facing ``detail`` string."""

    status_code: int = 400

    def __init__(self, detail: str) -> None:
        super().__init__(detail)
        self.detail = detail


class MalformedBodyError(IngestionError):
    """The request body is not valid JSON (or not valid UTF-8)."""

    status_code = 400


class InvalidSourceIdError(IngestionError):
    """``source_id`` is not 1–64 characters of ``[A-Za-z0-9_.-]``."""

    status_code = 400


class PayloadValidationError(IngestionError):
    """The normalized payload has a missing or invalid ``table``, ``payload`` or payload key."""

    status_code = 422


class UnsupportedContentTypeError(IngestionError):
    """The request is not declared as ``application/json``."""

    status_code = 415


class AdapterNotImplementedError(IngestionError):
    """The adapter selected for this source exists as an interface only."""

    status_code = 501

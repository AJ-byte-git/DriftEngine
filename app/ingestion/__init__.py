"""
app/ingestion
─────────────
Multi-source ingestion (docs/extended-features/plan.md § Layer 1).

    raw body ──► source_router (pick adapter by source_id: flat_json, nested_json, key_value)
             ──► adapter.normalize(raw_body) → NormalizedPayload
             ──► schema_normalizer.validate()  (table identifier, non-empty payload)

Errors are raised as ``IngestionError`` subclasses that carry the HTTP status
code the ``/ingest`` route returns (400 / 415 / 422).
"""

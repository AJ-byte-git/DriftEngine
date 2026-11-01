-- Dashboard DB Bootstrap
-- Run once manually before starting the dashboard for the first time.
--
-- Step 1 — create the database:
--   docker compose exec -T db psql -U postgres -c "CREATE DATABASE dashboard_db;"
--
-- Step 2 — bootstrap the table:
--   docker compose exec -T db psql -U postgres -d dashboard_db \
--     < scripts/bootstrap_dashboard_db.sql

CREATE TABLE IF NOT EXISTS analysis_sessions (
    id                   BIGSERIAL     PRIMARY KEY,
    triggered_at         TIMESTAMPTZ   NOT NULL DEFAULT CURRENT_TIMESTAMP,
    databases_in_context TEXT[]        NOT NULL,
    tables_in_context    TEXT[]        NOT NULL,
    summary              TEXT          NOT NULL,
    full_response        TEXT          NOT NULL,
    input_context        JSONB         NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_analysis_sessions_triggered_at
    ON analysis_sessions (triggered_at DESC);

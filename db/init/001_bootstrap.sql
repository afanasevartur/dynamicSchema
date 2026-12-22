CREATE SCHEMA IF NOT EXISTS raw;
CREATE SCHEMA IF NOT EXISTS control;
CREATE SCHEMA IF NOT EXISTS staging;
CREATE SCHEMA IF NOT EXISTS analytics;

-- Immutable-ish landing layer: preserve the source payload exactly as JSONB.
CREATE TABLE IF NOT EXISTS raw.events (
    event_id       TEXT PRIMARY KEY,
    source_file    TEXT NOT NULL,
    source_version TEXT NOT NULL,
    payload        JSONB NOT NULL,
    ingested_at    TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- One current definition per discovered field, plus an append-only change log.
CREATE TABLE IF NOT EXISTS control.schema_fields (
    field_name         TEXT PRIMARY KEY,
    pg_type            TEXT NOT NULL CHECK (pg_type IN ('boolean', 'bigint', 'numeric', 'text', 'jsonb')),
    first_seen_version TEXT NOT NULL,
    last_seen_version  TEXT NOT NULL,
    first_seen_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    last_seen_at       TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS control.schema_changes (
    change_id      BIGSERIAL PRIMARY KEY,
    field_name     TEXT NOT NULL,
    previous_type  TEXT,
    current_type   TEXT NOT NULL,
    source_version TEXT NOT NULL,
    changed_at     TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- These tables are extended by the ingestion process as fields appear.
CREATE TABLE IF NOT EXISTS staging.events (
    event_id       TEXT PRIMARY KEY,
    transformed_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS analytics.events (
    event_id       TEXT PRIMARY KEY,
    net_amount     NUMERIC,
    transformed_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE SCHEMA IF NOT EXISTS analytics;

CREATE TABLE IF NOT EXISTS analytics.log_events (
    event_id UUID PRIMARY KEY,
    schema_version TEXT NOT NULL,
    trace_id VARCHAR(32),

    event_timestamp TIMESTAMPTZ NOT NULL,
    service TEXT NOT NULL,
    level TEXT NOT NULL,
    message TEXT NOT NULL,

    error_category TEXT NOT NULL,
    classification_rule_id TEXT,
    classifier_version TEXT NOT NULL,

    source_topic TEXT NOT NULL,
    source_partition INTEGER NOT NULL
        CHECK (source_partition >= 0),
    source_offset BIGINT NOT NULL
        CHECK (source_offset >= 0),

    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_log_events_service_timestamp
    ON analytics.log_events (service, event_timestamp DESC);

CREATE INDEX IF NOT EXISTS idx_log_events_category_timestamp
    ON analytics.log_events (error_category, event_timestamp DESC);

CREATE INDEX IF NOT EXISTS idx_log_events_trace_id
    ON analytics.log_events (trace_id);
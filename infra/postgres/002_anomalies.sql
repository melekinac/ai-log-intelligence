CREATE TABLE IF NOT EXISTS analytics.anomaly_windows (
    service TEXT NOT NULL,
    window_start TIMESTAMPTZ NOT NULL,
    model_version TEXT NOT NULL,

    log_count INTEGER NOT NULL,
    error_count INTEGER NOT NULL,
    warning_count INTEGER NOT NULL,
    critical_count INTEGER NOT NULL,

    decision_score DOUBLE PRECISION NOT NULL,
    is_anomaly BOOLEAN NOT NULL,

    scored_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),

    PRIMARY KEY (service, window_start, model_version)
);

CREATE INDEX IF NOT EXISTS idx_anomaly_windows_detected
    ON analytics.anomaly_windows (window_start DESC)
    WHERE is_anomaly = TRUE;
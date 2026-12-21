from dataclasses import dataclass
from datetime import datetime

from psycopg import Connection
from psycopg.rows import TupleRow

from ai_log_intelligence.ml.anomaly_detector import AnomalyPrediction
from ai_log_intelligence.ml.features import WindowFeatures


@dataclass(frozen=True, slots=True)
class LogWindow:
    service: str
    window_start: datetime
    features: WindowFeatures


SELECT_WINDOWS = """
    SELECT
        service,
        date_bin(
            INTERVAL '5 minutes',
            event_timestamp,
            TIMESTAMPTZ '2000-01-01 00:00:00+00'
        ) AS window_start,
        COUNT(*) AS log_count,
        COUNT(*) FILTER (
            WHERE level IN ('ERROR', 'CRITICAL')
        ) AS error_count,
        COUNT(*) FILTER (
            WHERE level = 'WARNING'
        ) AS warning_count,
        COUNT(*) FILTER (
            WHERE level = 'CRITICAL'
        ) AS critical_count
    FROM analytics.log_events
    WHERE event_timestamp >= date_bin(
        INTERVAL '5 minutes',
        NOW() - make_interval(hours => %s),
        TIMESTAMPTZ '2000-01-01 00:00:00+00'
    )
    AND event_timestamp < date_bin(
        INTERVAL '5 minutes',
        NOW(),
        TIMESTAMPTZ '2000-01-01 00:00:00+00'
    )
    GROUP BY service, window_start
    ORDER BY window_start, service
"""


UPSERT_ANOMALY = """
    INSERT INTO analytics.anomaly_windows (
        service,
        window_start,
        model_version,
        log_count,
        error_count,
        warning_count,
        critical_count,
        decision_score,
        is_anomaly
    )
    VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
    ON CONFLICT (
        service,
        window_start,
        model_version
    )
    DO UPDATE SET
        log_count = EXCLUDED.log_count,
        error_count = EXCLUDED.error_count,
        warning_count = EXCLUDED.warning_count,
        critical_count = EXCLUDED.critical_count,
        decision_score = EXCLUDED.decision_score,
        is_anomaly = EXCLUDED.is_anomaly,
        scored_at = NOW()
"""


class PostgresAnomalyRepository:
    def __init__(
        self,
        connection: Connection[TupleRow],
    ) -> None:
        self._connection = connection

    def fetch_windows(
        self,
        lookback_hours: int,
    ) -> list[LogWindow]:
        with self._connection.cursor() as cursor:
            cursor.execute(
                SELECT_WINDOWS,
                (lookback_hours,),
            )

            rows = cursor.fetchall()

        return [
            LogWindow(
                service=row[0],
                window_start=row[1],
                features=WindowFeatures(
                    log_count=row[2],
                    error_count=row[3],
                    warning_count=row[4],
                    critical_count=row[5],
                ),
            )
            for row in rows
        ]

    def save(
        self,
        window: LogWindow,
        prediction: AnomalyPrediction,
    ) -> None:
        features = window.features

        with self._connection.transaction(), self._connection.cursor() as cursor:
            cursor.execute(
                UPSERT_ANOMALY,
                (
                    window.service,
                    window.window_start,
                    prediction.model_version,
                    features.log_count,
                    features.error_count,
                    features.warning_count,
                    features.critical_count,
                    prediction.decision_score,
                    prediction.is_anomaly,
                ),
            )

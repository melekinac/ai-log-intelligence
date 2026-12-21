from datetime import timedelta

from psycopg import Connection
from psycopg.rows import TupleRow

from ai_log_intelligence.domain.models.anomaly_incident import (
    AnomalyIncident,
)

SELECT_LATEST_ANOMALY = """
    SELECT
        service,
        window_start,
        log_count,
        error_count,
        decision_score,
        model_version
    FROM analytics.anomaly_windows
    WHERE is_anomaly = TRUE
      AND model_version = %s
    ORDER BY window_start DESC, service
    LIMIT 1
"""

SELECT_ERROR_BREAKDOWN = """
    SELECT
        error_category,
        COUNT(*) AS error_count,
        COUNT(*) FILTER (
            WHERE level = 'CRITICAL'
        ) AS critical_count
    FROM analytics.log_events
    WHERE service = %s
      AND event_timestamp >= %s
      AND event_timestamp < %s
      AND level IN ('ERROR', 'CRITICAL')
    GROUP BY error_category
    ORDER BY error_count DESC, error_category
    LIMIT 10
"""

SELECT_PREVIOUS_SUMMARY = """
    SELECT
        COUNT(*) AS log_count,
        COUNT(*) FILTER (
            WHERE level IN ('ERROR', 'CRITICAL')
        ) AS error_count
    FROM analytics.log_events
    WHERE service = %s
      AND event_timestamp >= %s
      AND event_timestamp < %s
"""


class PostgresInvestigationRepository:
    """Read-only access to incident investigation evidence."""

    def __init__(
        self,
        connection: Connection[TupleRow],
    ) -> None:
        self._connection = connection

    def fetch_latest_anomaly(
        self,
        model_version: str,
    ) -> AnomalyIncident | None:
        with self._connection.cursor() as cursor:
            cursor.execute(
                SELECT_LATEST_ANOMALY,
                (model_version,),
            )
            row = cursor.fetchone()

        if row is None:
            return None

        return AnomalyIncident(
            service=str(row[0]),
            window_start=row[1],
            log_count=int(row[2]),
            error_count=int(row[3]),
            decision_score=float(row[4]),
            model_version=str(row[5]),
        )

    def get_error_breakdown(
        self,
        incident: AnomalyIncident,
    ) -> dict[str, object]:
        window_end = incident.window_start + timedelta(minutes=5)

        with self._connection.cursor() as cursor:
            cursor.execute(
                SELECT_ERROR_BREAKDOWN,
                (
                    incident.service,
                    incident.window_start,
                    window_end,
                ),
            )
            rows = cursor.fetchall()

        return {
            "categories": [
                {
                    "category": str(row[0]),
                    "error_count": int(row[1]),
                    "critical_count": int(row[2]),
                }
                for row in rows
            ],
        }

    def get_previous_summary(
        self,
        incident: AnomalyIncident,
    ) -> dict[str, object]:
        previous_start = incident.window_start - timedelta(minutes=30)

        with self._connection.cursor() as cursor:
            cursor.execute(
                SELECT_PREVIOUS_SUMMARY,
                (
                    incident.service,
                    previous_start,
                    incident.window_start,
                ),
            )
            row = cursor.fetchone()

        if row is None:
            raise RuntimeError("Previous window summary could not be retrieved.")

        log_count = int(row[0])
        error_count = int(row[1])

        return {
            "window_minutes": 30,
            "log_count": log_count,
            "error_count": error_count,
            "error_rate": (round(error_count / log_count, 4) if log_count else None),
        }

import psycopg

from ai_log_intelligence.config.settings import Settings
from ai_log_intelligence.domain.models.log_classification import (
    LogClassification,
)
from ai_log_intelligence.domain.models.log_event import LogEvent
from ai_log_intelligence.exceptions.database import (
    DatabaseConnectionError,
    DatabaseInsertError,
)
from ai_log_intelligence.messaging.kafka_record import KafkaRecord

INSERT_LOG_EVENT = """
    INSERT INTO analytics.log_events (
        event_id,
        schema_version,
        trace_id,
        event_timestamp,
        service,
        level,
        message,
        error_category,
        classification_rule_id,
        classifier_version,
        source_topic,
        source_partition,
        source_offset
    )
    VALUES (
        %s, %s, %s, %s, %s, %s, %s,
        %s, %s, %s, %s, %s, %s
    )
    ON CONFLICT (event_id) DO NOTHING
"""


class PostgresLogRepository:
    """Persist classified log events with idempotent inserts."""

    def __init__(self, settings: Settings) -> None:
        password = settings.postgres_password

        if password is None or not password.get_secret_value():
            raise DatabaseConnectionError("PostgreSQL password is not configured.")

        try:
            self._connection = psycopg.connect(
                host=settings.postgres_host,
                port=settings.postgres_port,
                dbname=settings.postgres_db,
                user=settings.postgres_user,
                password=password.get_secret_value(),
                connect_timeout=5,
                autocommit=True,
            )

        except psycopg.Error as exc:
            raise DatabaseConnectionError("PostgreSQL connection failed.") from exc

    def save(
        self,
        event: LogEvent,
        classification: LogClassification,
        record: KafkaRecord,
    ) -> bool:
        """Return True when inserted, False when already persisted."""

        try:
            with self._connection.transaction(), self._connection.cursor() as cursor:
                cursor.execute(
                    INSERT_LOG_EVENT,
                    (
                        event.event_id,
                        event.schema_version,
                        event.trace_id,
                        event.timestamp,
                        event.service,
                        str(event.level),
                        event.message,
                        classification.category.value,
                        classification.rule_id,
                        classification.classifier_version,
                        record.topic,
                        record.partition,
                        record.offset,
                    ),
                )

                inserted = cursor.rowcount == 1

            return inserted

        except psycopg.Error as exc:
            raise DatabaseInsertError("Log event persistence failed.") from exc

    def close(self) -> None:
        self._connection.close()

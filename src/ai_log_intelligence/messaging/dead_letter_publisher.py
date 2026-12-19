import logging
from time import perf_counter

from confluent_kafka import Producer

from ai_log_intelligence.config.settings import Settings
from ai_log_intelligence.domain.models.dead_letter_event import DeadLetterEvent
from ai_log_intelligence.exceptions.messaging import (
    DeadLetterPublishError,
    KafkaPublishError,
)
from ai_log_intelligence.messaging.kafka_publisher import KafkaPublisher

logger = logging.getLogger(__name__)


class DeadLetterPublisher:
    """Publish rejected records to the dead-letter topic."""

    def __init__(
        self,
        settings: Settings,
        client: Producer | None = None,
    ) -> None:
        self._topic = settings.kafka_dead_letter_topic

        if self._topic == settings.kafka_raw_topic:
            raise ValueError("Dead-letter topic must differ from the source topic.")

        self._publisher = KafkaPublisher(
            settings,
            client=client,
            client_id=f"{settings.app_name}-dlq",
        )

    def publish(self, event: DeadLetterEvent) -> None:
        """Publish a dead-letter event with delivery confirmation."""

        started_at = perf_counter()

        context = {
            "failure_id": str(event.failure_id),
            "source_topic": event.source.topic,
            "source_partition": event.source.partition,
            "source_offset": event.source.offset,
            "destination_topic": self._topic,
            "original_error_code": event.error.code,
        }

        try:
            receipt = self._publisher.publish(
                topic=self._topic,
                key=str(event.failure_id).encode("utf-8"),
                value=event.model_dump_json().encode("utf-8"),
            )

        except KafkaPublishError as exc:
            logger.error(
                "Dead-letter event delivery failed",
                extra={
                    "operation": "publish_dead_letter",
                    "status": "failed",
                    "duration_ms": round((perf_counter() - started_at) * 1000, 2),
                    "error": {
                        "code": DeadLetterPublishError.error_code,
                        "detail": exc.reason,
                    },
                    "context": context,
                },
            )

            raise DeadLetterPublishError(
                "Dead-letter event delivery failed.",
                reason=exc.reason,
            ) from exc

        logger.info(
            "Dead-letter event published successfully",
            extra={
                "operation": "publish_dead_letter",
                "status": "success",
                "duration_ms": round((perf_counter() - started_at) * 1000, 2),
                "context": {
                    **context,
                    "destination_partition": receipt.partition,
                    "destination_offset": receipt.offset,
                    "payload_retention": event.payload_retention,
                },
            },
        )

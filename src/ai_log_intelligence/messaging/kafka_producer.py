import logging
from time import perf_counter

from confluent_kafka import Producer

from ai_log_intelligence.config.settings import Settings
from ai_log_intelligence.domain.models.log_event import LogEvent
from ai_log_intelligence.exceptions.messaging import KafkaPublishError
from ai_log_intelligence.messaging.kafka_publisher import KafkaPublisher

logger = logging.getLogger(__name__)


class KafkaProducer:
    """Publish validated log events."""

    def __init__(
        self,
        settings: Settings,
        client: Producer | None = None,
        *,
        topic: str | None = None,
    ) -> None:
        self._topic = settings.kafka_raw_topic if topic is None else topic

        self._publisher = KafkaPublisher(
            settings,
            client=client,
        )

    def publish(self, event: LogEvent) -> None:
        """Serialize and publish a log event."""

        started_at = perf_counter()

        try:
            receipt = self._publisher.publish(
                topic=self._topic,
                key=event.service.encode("utf-8"),
                value=event.model_dump_json().encode("utf-8"),
            )

        except KafkaPublishError as exc:
            logger.error(
                "Failed to confirm log event delivery",
                extra={
                    "operation": "publish_event",
                    "status": "failed",
                    "event_id": str(event.event_id),
                    "trace_id": event.trace_id,
                    "duration_ms": round((perf_counter() - started_at) * 1000, 2),
                    "error": {
                        "code": exc.error_code,
                        "detail": exc.reason,
                    },
                    "context": {
                        "service": event.service,
                        "topic": self._topic,
                    },
                },
            )
            raise

        logger.info(
            "Log event published successfully",
            extra={
                "operation": "publish_event",
                "status": "success",
                "event_id": str(event.event_id),
                "trace_id": event.trace_id,
                "duration_ms": round((perf_counter() - started_at) * 1000, 2),
                "context": {
                    "service": event.service,
                    "topic": receipt.topic,
                    "partition": receipt.partition,
                    "offset": receipt.offset,
                },
            },
        )

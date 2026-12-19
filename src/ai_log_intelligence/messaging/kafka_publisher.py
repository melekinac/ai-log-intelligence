from dataclasses import dataclass

from confluent_kafka import KafkaError, KafkaException, Message, Producer

from ai_log_intelligence.config.settings import Settings
from ai_log_intelligence.exceptions.messaging import KafkaPublishError


@dataclass(frozen=True, slots=True)
class DeliveryReceipt:
    """Confirmed Kafka message delivery metadata."""

    topic: str
    partition: int
    offset: int


class KafkaPublisher:
    """Reusable Kafka message delivery infrastructure."""

    def __init__(
        self,
        settings: Settings,
        client: Producer | None = None,
        client_id: str | None = None,
    ) -> None:
        self._flush_timeout = settings.kafka_message_timeout_ms / 1000 + 2

        self._client = (
            client
            if client is not None
            else Producer(
                {
                    "bootstrap.servers": settings.kafka_bootstrap_servers,
                    "broker.address.family": settings.kafka_broker_address_family,
                    "client.id": client_id or f"{settings.app_name}-producer",
                    "acks": "all",
                    "enable.idempotence": True,
                    "message.timeout.ms": settings.kafka_message_timeout_ms,
                    "compression.type": "lz4",
                    "allow.auto.create.topics": False,
                }
            )
        )

    def publish(
        self,
        topic: str,
        key: bytes,
        value: bytes,
    ) -> DeliveryReceipt:
        """Publish a message and confirm its delivery."""

        results: list[tuple[KafkaError | None, Message]] = []

        def delivery_callback(
            error: KafkaError | None,
            message: Message,
        ) -> None:
            results.append((error, message))

        try:
            self._client.produce(
                topic=topic,
                key=key,
                value=value,
                on_delivery=delivery_callback,
            )

            remaining = self._client.flush(self._flush_timeout)

        except (BufferError, KafkaException) as exc:
            raise KafkaPublishError(
                "Kafka publishing operation failed.",
                reason=type(exc).__name__,
            ) from exc

        if remaining or not results:
            raise KafkaPublishError(
                "Kafka message delivery could not be confirmed.",
                reason="DELIVERY_NOT_CONFIRMED",
            )

        error, message = results[0]

        if error is not None:
            raise KafkaPublishError(
                "Kafka reported a message delivery failure.",
                reason=error.name(),
            )

        partition = message.partition()
        offset = message.offset()

        if (
            message.topic() != topic
            or partition is None
            or offset is None
            or partition < 0
            or offset < 0
        ):
            raise KafkaPublishError(
                "Kafka delivery metadata is invalid.",
                reason="INVALID_DELIVERY_METADATA",
            )

        return DeliveryReceipt(
            topic=topic,
            partition=partition,
            offset=offset,
        )

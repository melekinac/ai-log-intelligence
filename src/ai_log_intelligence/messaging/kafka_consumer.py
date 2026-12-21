from confluent_kafka import Consumer, KafkaException, TopicPartition

from ai_log_intelligence.config.settings import Settings
from ai_log_intelligence.exceptions.messaging import (
    KafkaCommitError,
    KafkaConsumeError,
)
from ai_log_intelligence.messaging.kafka_record import KafkaRecord


class KafkaConsumer:
    """Consume Kafka records with explicit offset management."""

    def __init__(
        self,
        settings: Settings,
        client: Consumer | None = None,
        *,
        topic: str | None = None,
        group_id: str | None = None,
    ) -> None:
        self._topic = settings.kafka_raw_topic if topic is None else topic

        self._group_id = settings.kafka_consumer_group if group_id is None else group_id

        self._client = (
            client
            if client is not None
            else Consumer(
                {
                    "bootstrap.servers": settings.kafka_bootstrap_servers,
                    "broker.address.family": settings.kafka_broker_address_family,
                    "group.id": self._group_id,
                    "client.id": f"{settings.app_name}-{self._group_id}-consumer",
                    "enable.auto.commit": False,
                    "enable.auto.offset.store": False,
                    "auto.offset.reset": "earliest",
                    "allow.auto.create.topics": False,
                    "enable.partition.eof": False,
                }
            )
        )

    def subscribe(self) -> None:
        """Subscribe to the configured Kafka topic."""
        self._client.subscribe([self._topic])

    def poll(self, timeout: float = 1.0) -> KafkaRecord | None:
        """Read a Kafka record without committing its offset."""

        try:
            message = self._client.poll(timeout)

        except KafkaException as exc:
            raise KafkaConsumeError("Kafka poll operation failed.") from exc

        if message is None:
            return None

        error = message.error()

        if error is not None:
            raise KafkaConsumeError(f"Kafka consumption failed: {error.name()}")

        topic = message.topic()
        partition = message.partition()
        offset = message.offset()

        if topic is None or partition is None or offset is None:
            raise KafkaConsumeError("Kafka message metadata is incomplete.")

        return KafkaRecord(
            topic=topic,
            partition=partition,
            offset=offset,
            key=message.key(),
            payload=message.value(),
        )

    def commit(self, record: KafkaRecord) -> None:
        """Commit the next offset after successful processing."""

        next_offset = record.offset + 1

        try:
            committed = self._client.commit(
                offsets=[
                    TopicPartition(
                        record.topic,
                        record.partition,
                        next_offset,
                    )
                ],
                asynchronous=False,
            )

        except KafkaException as exc:
            raise KafkaCommitError("Kafka offset commit operation failed.") from exc

        if (
            not committed
            or len(committed) != 1
            or committed[0].error is not None
            or committed[0].topic != record.topic
            or committed[0].partition != record.partition
            or committed[0].offset != next_offset
        ):
            raise KafkaCommitError("Kafka offset commit could not be confirmed.")

    def close(self) -> None:
        """Gracefully close the consumer connection."""
        self._client.close()

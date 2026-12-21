import logging
from typing import Literal

from ai_log_intelligence.exceptions.validation import LogValidationError
from ai_log_intelligence.messaging.dead_letter_publisher import (
    DeadLetterPublisher,
)
from ai_log_intelligence.messaging.kafka_consumer import KafkaConsumer
from ai_log_intelligence.messaging.kafka_record import KafkaRecord
from ai_log_intelligence.persistence.postgres_log_repository import (
    PostgresLogRepository,
)
from ai_log_intelligence.services.dead_letter_factory import DeadLetterFactory
from ai_log_intelligence.services.log_classifier import LogClassifier
from ai_log_intelligence.services.log_processor import LogEventProcessor

logger = logging.getLogger(__name__)

type StorageOutcome = Literal["inserted", "duplicate", "dead_letter"]


class StoragePipeline:
    """Classify and persist validated Kafka records."""

    def __init__(
        self,
        consumer: KafkaConsumer,
        processor: LogEventProcessor,
        classifier: LogClassifier,
        repository: PostgresLogRepository,
        dead_letter_factory: DeadLetterFactory,
        dead_letter_publisher: DeadLetterPublisher,
    ) -> None:
        self._consumer = consumer
        self._processor = processor
        self._classifier = classifier
        self._repository = repository
        self._dead_letter_factory = dead_letter_factory
        self._dead_letter_publisher = dead_letter_publisher

    def process(self, record: KafkaRecord) -> StorageOutcome:
        outcome: StorageOutcome

        try:
            event = self._processor.process(record)

        except LogValidationError as exc:
            dead_letter = self._dead_letter_factory.create(
                record,
                exc,
            )

            self._dead_letter_publisher.publish(dead_letter)

            outcome = "dead_letter"

        else:
            classification = self._classifier.classify(event)

            inserted = self._repository.save(
                event,
                classification,
                record,
            )

            outcome = "inserted" if inserted else "duplicate"

        self._consumer.commit(record)

        logger.info(
            "Storage record processing completed",
            extra={
                "operation": "persist_event",
                "status": "success",
                "context": {
                    "topic": record.topic,
                    "partition": record.partition,
                    "offset": record.offset,
                    "outcome": outcome,
                    "committed_offset": record.offset + 1,
                },
            },
        )

        return outcome

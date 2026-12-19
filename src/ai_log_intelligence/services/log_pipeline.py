import logging
from time import perf_counter
from typing import Literal

from ai_log_intelligence.exceptions.validation import LogValidationError
from ai_log_intelligence.messaging.dead_letter_publisher import (
    DeadLetterPublisher,
)
from ai_log_intelligence.messaging.kafka_consumer import KafkaConsumer
from ai_log_intelligence.messaging.kafka_producer import KafkaProducer
from ai_log_intelligence.messaging.kafka_record import KafkaRecord
from ai_log_intelligence.services.dead_letter_factory import DeadLetterFactory
from ai_log_intelligence.services.log_processor import LogEventProcessor

logger = logging.getLogger(__name__)

type ProcessingOutcome = Literal["processed", "dead_letter"]


class LogProcessingPipeline:
    """Coordinate validation, routing and offset management."""

    def __init__(
        self,
        consumer: KafkaConsumer,
        processor: LogEventProcessor,
        processed_producer: KafkaProducer,
        dead_letter_factory: DeadLetterFactory,
        dead_letter_publisher: DeadLetterPublisher,
    ) -> None:
        self._consumer = consumer
        self._processor = processor
        self._processed_producer = processed_producer
        self._dead_letter_factory = dead_letter_factory
        self._dead_letter_publisher = dead_letter_publisher

    def process(self, record: KafkaRecord) -> ProcessingOutcome:
        """Process a record and commit after confirmed delivery."""

        started_at = perf_counter()

        context = {
            "topic": record.topic,
            "partition": record.partition,
            "offset": record.offset,
        }

        outcome: ProcessingOutcome

        try:
            event = self._processor.process(record)

        except LogValidationError as exc:
            logger.warning(
                "Incoming log event rejected",
                extra={
                    "operation": "validate_event",
                    "status": "rejected",
                    "error": {
                        "code": exc.error_code,
                        "details": exc.details,
                        "retryable": False,
                    },
                    "context": context,
                },
            )

            dead_letter = self._dead_letter_factory.create(
                record,
                exc,
            )

            self._dead_letter_publisher.publish(dead_letter)

            outcome = "dead_letter"

        else:
            self._processed_producer.publish(event)

            outcome = "processed"

        self._consumer.commit(record)

        logger.info(
            "Kafka record processing completed",
            extra={
                "operation": "process_record",
                "status": "success",
                "duration_ms": round((perf_counter() - started_at) * 1000, 2),
                "context": {
                    **context,
                    "outcome": outcome,
                    "committed_offset": record.offset + 1,
                },
            },
        )

        return outcome

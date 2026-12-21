import argparse
import logging
from time import perf_counter

from ai_log_intelligence.config.logging import configure_logging
from ai_log_intelligence.config.settings import Settings
from ai_log_intelligence.exceptions.database import (
    DatabaseConnectionError,
    DatabaseInsertError,
)
from ai_log_intelligence.exceptions.error_codes import ErrorCode
from ai_log_intelligence.exceptions.messaging import (
    KafkaCommitError,
    KafkaConsumeError,
    KafkaPublishError,
)
from ai_log_intelligence.messaging.dead_letter_publisher import (
    DeadLetterPublisher,
)
from ai_log_intelligence.messaging.kafka_consumer import KafkaConsumer
from ai_log_intelligence.persistence.postgres_log_repository import (
    PostgresLogRepository,
)
from ai_log_intelligence.services.dead_letter_factory import DeadLetterFactory
from ai_log_intelligence.services.log_classifier import LogClassifier
from ai_log_intelligence.services.log_processor import LogEventProcessor
from ai_log_intelligence.services.storage_pipeline import (
    StorageOutcome,
    StoragePipeline,
)

logger = logging.getLogger(__name__)


def main() -> int:
    parser = argparse.ArgumentParser(description="Classify and persist processed log events.")

    parser.add_argument("--idle-timeout", type=int, default=0)

    args = parser.parse_args()

    if args.idle_timeout < 0:
        parser.error("--idle-timeout must be non-negative.")

    settings = Settings()
    configure_logging(settings)

    consumer: KafkaConsumer | None = None
    repository: PostgresLogRepository | None = None

    counts: dict[StorageOutcome, int] = {
        "inserted": 0,
        "duplicate": 0,
        "dead_letter": 0,
    }

    started_at = perf_counter()
    exit_code = 0

    try:
        if (
            len(
                {
                    settings.kafka_raw_topic,
                    settings.kafka_processed_topic,
                    settings.kafka_dead_letter_topic,
                }
            )
            != 3
        ):
            raise ValueError("Pipeline topics must be distinct.")

        if settings.kafka_storage_consumer_group == settings.kafka_consumer_group:
            raise ValueError("Consumer groups must be distinct.")

        repository = PostgresLogRepository(settings)

        consumer = KafkaConsumer(
            settings,
            topic=settings.kafka_processed_topic,
            group_id=settings.kafka_storage_consumer_group,
        )

        pipeline = StoragePipeline(
            consumer=consumer,
            processor=LogEventProcessor(settings),
            classifier=LogClassifier(),
            repository=repository,
            dead_letter_factory=DeadLetterFactory(settings),
            dead_letter_publisher=DeadLetterPublisher(settings),
        )

        consumer.subscribe()

        logger.info(
            "Storage consumer started",
            extra={
                "operation": "startup",
                "status": "success",
                "context": {
                    "topic": settings.kafka_processed_topic,
                    "consumer_group": settings.kafka_storage_consumer_group,
                },
            },
        )

        last_activity = perf_counter()

        while True:
            record = consumer.poll(timeout=1.0)

            if record is None:
                if args.idle_timeout > 0 and perf_counter() - last_activity >= args.idle_timeout:
                    break

                continue

            outcome = pipeline.process(record)
            counts[outcome] += 1

            last_activity = perf_counter()

    except KeyboardInterrupt:
        exit_code = 130

    except (
        DatabaseConnectionError,
        DatabaseInsertError,
        KafkaConsumeError,
        KafkaCommitError,
        KafkaPublishError,
    ) as exc:
        exit_code = 1

        logger.error(
            "Storage processing failed",
            extra={
                "operation": "persist_event",
                "status": "failed",
                "error": {
                    "code": exc.error_code,
                    "type": type(exc).__name__,
                },
            },
        )

    except Exception as exc:
        exit_code = 1

        logger.error(
            "Unexpected storage failure",
            extra={
                "operation": "persist_event",
                "status": "failed",
                "error": {
                    "code": ErrorCode.UNEXPECTED_ERROR,
                    "type": type(exc).__name__,
                },
            },
        )

    finally:
        for resource in (consumer, repository):
            if resource is not None:
                try:
                    resource.close()
                except Exception as exc:
                    exit_code = 1

                    logger.error(
                        "Resource shutdown failed",
                        extra={
                            "operation": "shutdown",
                            "status": "failed",
                            "error": {
                                "code": ErrorCode.UNEXPECTED_ERROR,
                                "type": type(exc).__name__,
                            },
                        },
                    )

    logger.info(
        "Storage consumer terminated",
        extra={
            "operation": "shutdown",
            "status": (
                "success" if exit_code == 0 else "interrupted" if exit_code == 130 else "failed"
            ),
            "duration_ms": round(
                (perf_counter() - started_at) * 1000,
                2,
            ),
            "context": {
                "inserted": counts["inserted"],
                "duplicate": counts["duplicate"],
                "dead_letter": counts["dead_letter"],
                "total_count": sum(counts.values()),
                "exit_code": exit_code,
            },
        },
    )

    return exit_code


if __name__ == "__main__":
    raise SystemExit(main())

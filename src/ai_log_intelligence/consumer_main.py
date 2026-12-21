import argparse
import logging
from time import perf_counter

from ai_log_intelligence.config.logging import configure_logging
from ai_log_intelligence.config.settings import Settings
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
from ai_log_intelligence.messaging.kafka_producer import KafkaProducer
from ai_log_intelligence.services.dead_letter_factory import DeadLetterFactory
from ai_log_intelligence.services.log_pipeline import LogProcessingPipeline
from ai_log_intelligence.services.log_processor import LogEventProcessor

logger = logging.getLogger(__name__)


def main() -> int:
    parser = argparse.ArgumentParser(description="Run the Kafka log processing pipeline.")

    parser.add_argument("--count", type=int, default=0)
    parser.add_argument("--idle-timeout", type=int, default=0)

    args = parser.parse_args()

    if args.count < 0 or args.idle_timeout < 0:
        parser.error("Arguments must be non-negative.")

    settings = Settings()
    configure_logging(settings)

    consumer: KafkaConsumer | None = None

    processed_count = 0
    dead_letter_count = 0
    exit_code = 0
    started_at = perf_counter()

    try:
        topics = {
            settings.kafka_raw_topic,
            settings.kafka_processed_topic,
            settings.kafka_dead_letter_topic,
        }

        if len(topics) != 3:
            raise ValueError("Pipeline topics must be distinct.")

        consumer = KafkaConsumer(settings)

        pipeline = LogProcessingPipeline(
            consumer=consumer,
            processor=LogEventProcessor(settings),
            processed_producer=KafkaProducer(
                settings,
                topic=settings.kafka_processed_topic,
            ),
            dead_letter_factory=DeadLetterFactory(settings),
            dead_letter_publisher=DeadLetterPublisher(settings),
        )

        consumer.subscribe()

        logger.info(
            "Log consumer started",
            extra={
                "operation": "startup",
                "status": "success",
                "context": {
                    "topic": settings.kafka_raw_topic,
                    "consumer_group": settings.kafka_consumer_group,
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

            if outcome == "processed":
                processed_count += 1
            else:
                dead_letter_count += 1

            last_activity = perf_counter()

            if args.count > 0 and processed_count + dead_letter_count >= args.count:
                break

    except KeyboardInterrupt:
        exit_code = 130

    except (
        KafkaConsumeError,
        KafkaCommitError,
        KafkaPublishError,
    ) as exc:
        exit_code = 1

        logger.error(
            "Kafka processing failed",
            extra={
                "operation": "consume",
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
            "Unexpected consumer failure",
            extra={
                "operation": "consume",
                "status": "failed",
                "error": {
                    "code": ErrorCode.UNEXPECTED_ERROR,
                    "type": type(exc).__name__,
                },
            },
        )

    finally:
        if consumer is not None:
            try:
                consumer.close()
            except Exception as exc:
                exit_code = 1

                logger.error(
                    "Consumer shutdown failed",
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
        "Log consumer terminated",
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
                "processed_count": processed_count,
                "dead_letter_count": dead_letter_count,
                "total_count": processed_count + dead_letter_count,
                "exit_code": exit_code,
            },
        },
    )

    return exit_code


if __name__ == "__main__":
    raise SystemExit(main())

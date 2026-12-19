import argparse
import logging
from time import perf_counter

from ai_log_intelligence.config.logging import configure_logging
from ai_log_intelligence.config.settings import Settings
from ai_log_intelligence.exceptions.messaging import KafkaPublishError
from ai_log_intelligence.messaging.kafka_producer import KafkaProducer
from ai_log_intelligence.services.log_generator import LogEventGenerator

logger = logging.getLogger(__name__)


def main() -> int:
    parser = argparse.ArgumentParser(description="Generate and publish synthetic log events.")

    parser.add_argument(
        "--count",
        type=int,
        default=10,
        help="Number of log events to publish.",
    )

    args = parser.parse_args()

    if args.count <= 0:
        parser.error("--count must be greater than zero")

    settings = Settings()
    configure_logging(settings)

    generator = LogEventGenerator()
    producer = KafkaProducer(settings)

    started_at = perf_counter()
    published_count = 0

    logger.info(
        "Log producer started",
        extra={
            "operation": "startup",
            "status": "success",
            "context": {
                "topic": settings.kafka_raw_topic,
                "requested_count": args.count,
            },
        },
    )

    try:
        for _ in range(args.count):
            event = generator.generate()
            producer.publish(event)
            published_count += 1

    except KafkaPublishError:
        logger.error(
            "Producer execution failed",
            extra={
                "operation": "publish_batch",
                "status": "failed",
                "context": {
                    "requested_count": args.count,
                    "confirmed_count": published_count,
                },
            },
        )
        return 1

    except KeyboardInterrupt:
        logger.warning(
            "Producer interrupted by user",
            extra={
                "operation": "shutdown",
                "status": "interrupted",
                "context": {
                    "confirmed_count": published_count,
                },
            },
        )
        return 130

    logger.info(
        "Log producer completed",
        extra={
            "operation": "shutdown",
            "status": "success",
            "duration_ms": round((perf_counter() - started_at) * 1000, 2),
            "context": {
                "requested_count": args.count,
                "confirmed_count": published_count,
            },
        },
    )

    return 0


if __name__ == "__main__":
    raise SystemExit(main())

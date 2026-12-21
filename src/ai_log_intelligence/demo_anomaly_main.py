from datetime import UTC, datetime, timedelta

from ai_log_intelligence.config.settings import Settings
from ai_log_intelligence.domain.models.log_event import LogEvent
from ai_log_intelligence.messaging.kafka_producer import KafkaProducer
from ai_log_intelligence.services.log_generator import LogEventGenerator

MESSAGES = {
    "INFO": "Payment completed successfully",
    "WARNING": "Database connection latency high",
    "ERROR": "Database connection failed",
    "CRITICAL": "Database connection pool exhausted",
}


def main() -> int:
    producer = KafkaProducer(Settings())
    generator = LogEventGenerator()

    now = datetime.now(UTC)

    current_window = now.replace(
        minute=(now.minute // 5) * 5,
        second=0,
        microsecond=0,
    )

    normal_window = current_window - timedelta(minutes=30)
    anomaly_window = current_window - timedelta(minutes=20)

    scenarios = (
        (
            normal_window,
            (
                ("INFO", 44),
                ("WARNING", 4),
                ("ERROR", 2),
            ),
        ),
        (
            anomaly_window,
            (
                ("INFO", 8),
                ("WARNING", 4),
                ("ERROR", 28),
                ("CRITICAL", 10),
            ),
        ),
    )

    total = 0

    for window_start, levels in scenarios:
        event_index = 0

        for level, count in levels:
            for _ in range(count):
                payload = generator.generate().model_dump(mode="python")

                payload.update(
                    {
                        "service": "payment-service",
                        "level": level,
                        "message": MESSAGES[level],
                        "timestamp": (window_start + timedelta(seconds=event_index * 4)),
                    }
                )

                event = LogEvent.model_validate(payload)

                producer.publish(event)

                event_index += 1
                total += 1

    print(f"Published {total} synthetic log events.")
    print(f"Normal window: {normal_window.isoformat()}")
    print(f"Anomaly window: {anomaly_window.isoformat()}")

    return 0


if __name__ == "__main__":
    raise SystemExit(main())

from unittest.mock import Mock

import pytest
from confluent_kafka import KafkaError, Message, Producer

from ai_log_intelligence.config.settings import Settings
from ai_log_intelligence.domain.models.dead_letter_event import DeadLetterEvent
from ai_log_intelligence.exceptions.error_codes import ErrorCode
from ai_log_intelligence.exceptions.messaging import DeadLetterPublishError
from ai_log_intelligence.exceptions.validation import LogValidationError
from ai_log_intelligence.messaging.dead_letter_publisher import (
    DeadLetterPublisher,
)
from ai_log_intelligence.messaging.kafka_record import KafkaRecord
from ai_log_intelligence.services.dead_letter_factory import DeadLetterFactory


@pytest.fixture
def settings() -> Settings:
    return Settings(
        _env_file=None,
        app_env="testing",
        kafka_raw_topic="raw-logs",
        kafka_dead_letter_topic="dead-letter-logs",
        dlq_store_raw_payload=False,
    )


@pytest.fixture
def client() -> Mock:
    return Mock(spec=Producer)


@pytest.fixture
def event(settings: Settings) -> DeadLetterEvent:
    record = KafkaRecord(
        topic="raw-logs",
        partition=1,
        offset=145,
        key=b"payment-service",
        payload=b'{"event_id": "invalid-uuid"}',
    )

    error = LogValidationError(
        ErrorCode.SCHEMA_VALIDATION_FAILED,
        [
            {
                "field": "event_id",
                "validation_type": "uuid_parsing",
            }
        ],
    )

    return DeadLetterFactory(settings).create(
        record,
        error,
    )


def test_publish_dead_letter_successfully(
    settings: Settings,
    client: Mock,
    event: DeadLetterEvent,
) -> None:
    message = Mock(spec=Message)

    message.topic.return_value = "dead-letter-logs"
    message.partition.return_value = 1
    message.offset.return_value = 10

    def flush(timeout: float) -> int:
        callback = client.produce.call_args.kwargs["on_delivery"]
        callback(None, message)
        return 0

    client.flush.side_effect = flush

    publisher = DeadLetterPublisher(settings, client=client)
    publisher.publish(event)

    client.produce.assert_called_once()

    arguments = client.produce.call_args.kwargs

    assert arguments["topic"] == "dead-letter-logs"
    assert arguments["key"] == str(event.failure_id).encode("utf-8")
    assert arguments["value"] == event.model_dump_json().encode("utf-8")


def test_publish_handles_delivery_error(
    settings: Settings,
    client: Mock,
    event: DeadLetterEvent,
) -> None:
    message = Mock(spec=Message)
    error = Mock(spec=KafkaError)

    error.name.return_value = "_MSG_TIMED_OUT"

    def flush(timeout: float) -> int:
        callback = client.produce.call_args.kwargs["on_delivery"]
        callback(error, message)
        return 0

    client.flush.side_effect = flush

    publisher = DeadLetterPublisher(settings, client=client)

    with pytest.raises(DeadLetterPublishError) as exc:
        publisher.publish(event)

    assert exc.value.error_code == ErrorCode.DLQ_PUBLISH_FAILED
    assert exc.value.reason == "_MSG_TIMED_OUT"


def test_publish_rejects_unconfirmed_delivery(
    settings: Settings,
    client: Mock,
    event: DeadLetterEvent,
) -> None:
    client.flush.return_value = 0

    publisher = DeadLetterPublisher(settings, client=client)

    with pytest.raises(DeadLetterPublishError) as exc:
        publisher.publish(event)

    assert exc.value.reason == "DELIVERY_NOT_CONFIRMED"


def test_publish_rejects_invalid_delivery_metadata(
    settings: Settings,
    client: Mock,
    event: DeadLetterEvent,
) -> None:
    message = Mock(spec=Message)

    message.topic.return_value = "dead-letter-logs"
    message.partition.return_value = 1
    message.offset.return_value = -1

    def flush(timeout: float) -> int:
        callback = client.produce.call_args.kwargs["on_delivery"]
        callback(None, message)
        return 0

    client.flush.side_effect = flush

    publisher = DeadLetterPublisher(settings, client=client)

    with pytest.raises(DeadLetterPublishError) as exc:
        publisher.publish(event)

    assert exc.value.reason == "INVALID_DELIVERY_METADATA"


def test_reject_same_source_and_dead_letter_topic(
    client: Mock,
) -> None:
    settings = Settings(
        _env_file=None,
        app_env="testing",
        kafka_raw_topic="raw-logs",
        kafka_dead_letter_topic="raw-logs",
    )

    with pytest.raises(ValueError):
        DeadLetterPublisher(settings, client=client)

    client.produce.assert_not_called()

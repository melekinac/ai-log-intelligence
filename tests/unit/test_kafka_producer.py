from unittest.mock import Mock

import pytest
from confluent_kafka import KafkaError, KafkaException, Message, Producer

from ai_log_intelligence.config.settings import Settings
from ai_log_intelligence.exceptions.messaging import KafkaPublishError
from ai_log_intelligence.messaging.kafka_producer import KafkaProducer
from ai_log_intelligence.services.log_generator import LogEventGenerator


@pytest.fixture
def settings() -> Settings:
    return Settings(
        _env_file=None,
        app_env="testing",
        kafka_raw_topic="raw-logs",
    )


@pytest.fixture
def client() -> Mock:
    return Mock(spec=Producer)


def test_publish_successfully(
    settings: Settings,
    client: Mock,
) -> None:
    message = Mock(spec=Message)

    message.topic.return_value = "raw-logs"
    message.partition.return_value = 1
    message.offset.return_value = 10

    def flush(timeout: float) -> int:
        callback = client.produce.call_args.kwargs["on_delivery"]
        callback(None, message)
        return 0

    client.flush.side_effect = flush

    producer = KafkaProducer(settings, client=client)
    event = LogEventGenerator().generate()

    producer.publish(event)

    client.produce.assert_called_once()
    client.flush.assert_called_once()

    arguments = client.produce.call_args.kwargs

    assert arguments["topic"] == settings.kafka_raw_topic
    assert arguments["key"] == event.service.encode("utf-8")
    assert arguments["value"] == event.model_dump_json().encode("utf-8")


def test_publish_handles_delivery_failure(
    settings: Settings,
    client: Mock,
) -> None:
    message = Mock(spec=Message)

    error = Mock(spec=KafkaError)
    error.name.return_value = "_MSG_TIMED_OUT"

    def flush(timeout: float) -> int:
        callback = client.produce.call_args.kwargs["on_delivery"]
        callback(error, message)
        return 0

    client.flush.side_effect = flush

    producer = KafkaProducer(settings, client=client)

    with pytest.raises(KafkaPublishError):
        producer.publish(LogEventGenerator().generate())


@pytest.mark.parametrize("remaining", [0, 1])
def test_publish_rejects_unconfirmed_delivery(
    settings: Settings,
    client: Mock,
    remaining: int,
) -> None:
    client.flush.return_value = remaining

    producer = KafkaProducer(settings, client=client)

    with pytest.raises(KafkaPublishError):
        producer.publish(LogEventGenerator().generate())


def test_publish_handles_full_buffer(
    settings: Settings,
    client: Mock,
) -> None:
    client.produce.side_effect = BufferError("Producer queue is full")

    producer = KafkaProducer(settings, client=client)

    with pytest.raises(KafkaPublishError):
        producer.publish(LogEventGenerator().generate())


def test_publish_handles_kafka_exception(
    settings: Settings,
    client: Mock,
) -> None:
    client.produce.side_effect = KafkaException(KafkaError(KafkaError._TRANSPORT))

    producer = KafkaProducer(settings, client=client)

    with pytest.raises(KafkaPublishError):
        producer.publish(LogEventGenerator().generate())

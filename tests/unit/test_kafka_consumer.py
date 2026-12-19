from unittest.mock import Mock

import pytest
from confluent_kafka import (
    Consumer,
    KafkaError,
    KafkaException,
    Message,
    TopicPartition,
)

from ai_log_intelligence.config.settings import Settings
from ai_log_intelligence.exceptions.messaging import (
    KafkaCommitError,
    KafkaConsumeError,
)
from ai_log_intelligence.messaging.kafka_consumer import KafkaConsumer
from ai_log_intelligence.messaging.kafka_record import KafkaRecord


@pytest.fixture
def client() -> Mock:
    return Mock(spec=Consumer)


@pytest.fixture
def consumer(client: Mock) -> KafkaConsumer:
    settings = Settings(
        _env_file=None,
        app_env="testing",
        kafka_raw_topic="raw-logs",
    )

    return KafkaConsumer(settings, client=client)


@pytest.fixture
def record() -> KafkaRecord:
    return KafkaRecord(
        topic="raw-logs",
        partition=1,
        offset=145,
        key=b"payment-service",
        payload=b'{"message": "Payment completed"}',
    )


def test_subscribe(
    consumer: KafkaConsumer,
    client: Mock,
) -> None:
    consumer.subscribe()

    client.subscribe.assert_called_once_with(["raw-logs"])


def test_poll_returns_none_when_no_message(
    consumer: KafkaConsumer,
    client: Mock,
) -> None:
    client.poll.return_value = None

    assert consumer.poll() is None

    client.commit.assert_not_called()


def test_poll_returns_kafka_record(
    consumer: KafkaConsumer,
    client: Mock,
    record: KafkaRecord,
) -> None:
    message = Mock(spec=Message)

    message.error.return_value = None
    message.topic.return_value = record.topic
    message.partition.return_value = record.partition
    message.offset.return_value = record.offset
    message.key.return_value = record.key
    message.value.return_value = record.payload

    client.poll.return_value = message

    result = consumer.poll()

    assert result == record

    client.commit.assert_not_called()


def test_poll_handles_message_error(
    consumer: KafkaConsumer,
    client: Mock,
) -> None:
    message = Mock(spec=Message)

    message.error.return_value = KafkaError(KafkaError._TRANSPORT)

    client.poll.return_value = message

    with pytest.raises(KafkaConsumeError):
        consumer.poll()

    client.commit.assert_not_called()


def test_poll_handles_kafka_exception(
    consumer: KafkaConsumer,
    client: Mock,
) -> None:
    client.poll.side_effect = KafkaException(KafkaError(KafkaError._TRANSPORT))

    with pytest.raises(KafkaConsumeError):
        consumer.poll()


def test_commit_uses_next_offset(
    consumer: KafkaConsumer,
    client: Mock,
    record: KafkaRecord,
) -> None:
    client.commit.return_value = [TopicPartition("raw-logs", 1, 146)]

    consumer.commit(record)

    client.commit.assert_called_once()

    arguments = client.commit.call_args.kwargs
    offsets = arguments["offsets"]

    assert arguments["asynchronous"] is False
    assert offsets[0].topic == record.topic
    assert offsets[0].partition == record.partition
    assert offsets[0].offset == record.offset + 1


@pytest.mark.parametrize(
    "committed",
    [
        None,
        [],
        [TopicPartition("raw-logs", 1, 145)],
    ],
)
def test_commit_rejects_unconfirmed_offset(
    consumer: KafkaConsumer,
    client: Mock,
    record: KafkaRecord,
    committed: list[TopicPartition] | None,
) -> None:
    client.commit.return_value = committed

    with pytest.raises(KafkaCommitError):
        consumer.commit(record)


def test_commit_handles_partition_error(
    consumer: KafkaConsumer,
    client: Mock,
    record: KafkaRecord,
) -> None:
    partition = Mock(spec=TopicPartition)

    partition.error = KafkaError(KafkaError._TRANSPORT)

    client.commit.return_value = [partition]

    with pytest.raises(KafkaCommitError):
        consumer.commit(record)


def test_commit_handles_kafka_exception(
    consumer: KafkaConsumer,
    client: Mock,
    record: KafkaRecord,
) -> None:
    client.commit.side_effect = KafkaException(KafkaError(KafkaError._TRANSPORT))

    with pytest.raises(KafkaCommitError):
        consumer.commit(record)


def test_close(
    consumer: KafkaConsumer,
    client: Mock,
) -> None:
    consumer.close()

    client.close.assert_called_once()

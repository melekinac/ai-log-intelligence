from dataclasses import replace
from unittest.mock import Mock, call

import pytest

from ai_log_intelligence.config.settings import Settings
from ai_log_intelligence.exceptions.error_codes import ErrorCode
from ai_log_intelligence.exceptions.messaging import (
    DeadLetterPublishError,
    KafkaCommitError,
    KafkaPublishError,
)
from ai_log_intelligence.messaging.dead_letter_publisher import (
    DeadLetterPublisher,
)
from ai_log_intelligence.messaging.kafka_consumer import KafkaConsumer
from ai_log_intelligence.messaging.kafka_producer import KafkaProducer
from ai_log_intelligence.messaging.kafka_record import KafkaRecord
from ai_log_intelligence.services.dead_letter_factory import (
    DeadLetterFactory,
)
from ai_log_intelligence.services.log_generator import LogEventGenerator
from ai_log_intelligence.services.log_pipeline import LogProcessingPipeline
from ai_log_intelligence.services.log_processor import LogEventProcessor


@pytest.fixture
def dependencies():
    settings = Settings(app_env="testing")

    consumer = Mock(spec=KafkaConsumer)
    producer = Mock(spec=KafkaProducer)
    dlq = Mock(spec=DeadLetterPublisher)

    pipeline = LogProcessingPipeline(
        consumer=consumer,
        processor=LogEventProcessor(settings),
        processed_producer=producer,
        dead_letter_factory=DeadLetterFactory(settings),
        dead_letter_publisher=dlq,
    )

    history = Mock()
    history.attach_mock(consumer, "consumer")
    history.attach_mock(producer, "producer")
    history.attach_mock(dlq, "dlq")

    return pipeline, consumer, producer, dlq, history


@pytest.fixture
def valid_record():
    event = LogEventGenerator().generate()

    return KafkaRecord(
        topic="raw-logs",
        partition=1,
        offset=42,
        key=event.service.encode("utf-8"),
        payload=event.model_dump_json().encode("utf-8"),
    )


def test_valid_record_is_published_before_commit(
    dependencies,
    valid_record,
):
    pipeline, consumer, producer, dlq, history = dependencies

    result = pipeline.process(valid_record)

    assert result == "processed"

    producer.publish.assert_called_once()
    consumer.commit.assert_called_once_with(valid_record)
    dlq.publish.assert_not_called()

    assert [item[0] for item in history.mock_calls] == [
        "producer.publish",
        "consumer.commit",
    ]


def test_invalid_record_is_sent_to_dlq_before_commit(
    dependencies,
    valid_record,
):
    pipeline, consumer, producer, dlq, history = dependencies

    invalid_record = replace(valid_record, payload=b"{invalid-json")

    result = pipeline.process(invalid_record)

    assert result == "dead_letter"

    producer.publish.assert_not_called()
    dlq.publish.assert_called_once()
    consumer.commit.assert_called_once_with(invalid_record)

    dead_letter = dlq.publish.call_args.args[0]

    assert dead_letter.error.code == ErrorCode.INVALID_JSON_PAYLOAD
    assert dead_letter.source.offset == invalid_record.offset

    assert [item[0] for item in history.mock_calls] == [
        "dlq.publish",
        "consumer.commit",
    ]


def test_publish_failure_does_not_commit_offset(
    dependencies,
    valid_record,
):
    pipeline, consumer, producer, dlq, _ = dependencies

    producer.publish.side_effect = KafkaPublishError("Kafka delivery failed.")

    with pytest.raises(KafkaPublishError):
        pipeline.process(valid_record)

    consumer.commit.assert_not_called()
    dlq.publish.assert_not_called()


def test_dlq_failure_does_not_commit_offset(
    dependencies,
    valid_record,
):
    pipeline, consumer, producer, dlq, _ = dependencies

    invalid_record = replace(valid_record, payload=b"{invalid-json")

    dlq.publish.side_effect = DeadLetterPublishError("Dead letter delivery failed.")

    with pytest.raises(DeadLetterPublishError):
        pipeline.process(invalid_record)

    consumer.commit.assert_not_called()
    producer.publish.assert_not_called()


def test_commit_failure_is_propagated(
    dependencies,
    valid_record,
):
    pipeline, consumer, producer, _, history = dependencies

    consumer.commit.side_effect = KafkaCommitError("Offset commit failed.")

    with pytest.raises(KafkaCommitError):
        pipeline.process(valid_record)

    producer.publish.assert_called_once()

    assert history.mock_calls[-1] == call.consumer.commit(valid_record)

from dataclasses import replace
from unittest.mock import Mock

import pytest

from ai_log_intelligence.config.settings import Settings
from ai_log_intelligence.domain.models.log_classification import ErrorCategory
from ai_log_intelligence.domain.models.log_event import LogEvent
from ai_log_intelligence.exceptions.database import DatabaseInsertError
from ai_log_intelligence.exceptions.messaging import (
    DeadLetterPublishError,
    KafkaCommitError,
)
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
from ai_log_intelligence.services.log_generator import LogEventGenerator
from ai_log_intelligence.services.log_processor import LogEventProcessor
from ai_log_intelligence.services.storage_pipeline import StoragePipeline


@pytest.fixture
def dependencies():
    settings = Settings(app_env="testing")

    consumer = Mock(spec=KafkaConsumer)
    repository = Mock(spec=PostgresLogRepository)
    dlq = Mock(spec=DeadLetterPublisher)

    pipeline = StoragePipeline(
        consumer=consumer,
        processor=LogEventProcessor(settings),
        classifier=LogClassifier(),
        repository=repository,
        dead_letter_factory=DeadLetterFactory(settings),
        dead_letter_publisher=dlq,
    )

    history = Mock()
    history.attach_mock(consumer, "consumer")
    history.attach_mock(repository, "repository")
    history.attach_mock(dlq, "dlq")

    return pipeline, consumer, repository, dlq, history


@pytest.fixture
def record():
    payload = LogEventGenerator().generate().model_dump(mode="json")

    payload["level"] = "ERROR"
    payload["message"] = "Database connection failed"

    event = LogEvent.model_validate(payload)

    return KafkaRecord(
        topic="processed-logs",
        partition=1,
        offset=42,
        key=event.service.encode("utf-8"),
        payload=event.model_dump_json().encode("utf-8"),
    )


@pytest.mark.parametrize(
    ("inserted", "expected"),
    [
        (True, "inserted"),
        (False, "duplicate"),
    ],
)
def test_persist_before_commit(
    dependencies,
    record,
    inserted,
    expected,
):
    pipeline, consumer, repository, dlq, history = dependencies

    repository.save.return_value = inserted

    result = pipeline.process(record)

    assert result == expected

    repository.save.assert_called_once()
    consumer.commit.assert_called_once_with(record)
    dlq.publish.assert_not_called()

    classification = repository.save.call_args.args[1]

    assert classification.category == ErrorCategory.DATABASE

    assert [item[0] for item in history.mock_calls] == [
        "repository.save",
        "consumer.commit",
    ]


def test_database_failure_does_not_commit(dependencies, record):
    pipeline, consumer, repository, dlq, _ = dependencies

    repository.save.side_effect = DatabaseInsertError("Database insert failed.")

    with pytest.raises(DatabaseInsertError):
        pipeline.process(record)

    consumer.commit.assert_not_called()
    dlq.publish.assert_not_called()


def test_invalid_record_is_sent_to_dlq(dependencies, record):
    pipeline, consumer, repository, dlq, history = dependencies

    invalid_record = replace(record, payload=b"{invalid")

    assert pipeline.process(invalid_record) == "dead_letter"

    repository.save.assert_not_called()
    dlq.publish.assert_called_once()
    consumer.commit.assert_called_once_with(invalid_record)

    assert [item[0] for item in history.mock_calls] == [
        "dlq.publish",
        "consumer.commit",
    ]


def test_dlq_failure_does_not_commit(dependencies, record):
    pipeline, consumer, repository, dlq, _ = dependencies

    invalid_record = replace(record, payload=b"{invalid")

    dlq.publish.side_effect = DeadLetterPublishError("DLQ delivery failed.")

    with pytest.raises(DeadLetterPublishError):
        pipeline.process(invalid_record)

    consumer.commit.assert_not_called()
    repository.save.assert_not_called()


def test_commit_failure_is_propagated(dependencies, record):
    pipeline, consumer, repository, _, history = dependencies

    repository.save.return_value = True

    consumer.commit.side_effect = KafkaCommitError("Offset commit failed.")

    with pytest.raises(KafkaCommitError):
        pipeline.process(record)

    assert [item[0] for item in history.mock_calls] == [
        "repository.save",
        "consumer.commit",
    ]

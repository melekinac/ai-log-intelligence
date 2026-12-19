from base64 import b64decode
from dataclasses import replace
from hashlib import sha256
from typing import Literal

import pytest

from ai_log_intelligence.config.settings import Settings
from ai_log_intelligence.exceptions.error_codes import ErrorCode
from ai_log_intelligence.exceptions.validation import LogValidationError
from ai_log_intelligence.messaging.kafka_record import KafkaRecord
from ai_log_intelligence.services.dead_letter_factory import DeadLetterFactory


@pytest.fixture
def record() -> KafkaRecord:
    return KafkaRecord(
        topic="raw-logs",
        partition=1,
        offset=145,
        key=b"payment-service",
        payload=b'{"event_id": "invalid-uuid"}',
    )


@pytest.fixture
def error() -> LogValidationError:
    return LogValidationError(
        ErrorCode.SCHEMA_VALIDATION_FAILED,
        [
            {
                "field": "event_id",
                "validation_type": "uuid_parsing",
            }
        ],
    )


@pytest.fixture
def factory() -> DeadLetterFactory:
    settings = Settings(
        _env_file=None,
        app_env="testing",
        dlq_store_raw_payload=False,
        max_log_payload_bytes=65536,
    )

    return DeadLetterFactory(settings)


def test_create_metadata_only_event(
    factory: DeadLetterFactory,
    record: KafkaRecord,
    error: LogValidationError,
) -> None:
    event = factory.create(record, error)

    assert event.source.topic == record.topic
    assert event.source.partition == record.partition
    assert event.source.offset == record.offset

    assert event.schema_version == "1.0"
    assert event.error.code == ErrorCode.SCHEMA_VALIDATION_FAILED.value

    assert event.payload_retention == "metadata_only"
    assert event.original_payload_base64 is None
    assert event.original_key_base64 is None

    assert record.payload is not None

    assert event.payload_size_bytes == len(record.payload)
    assert event.payload_sha256 == sha256(record.payload).hexdigest()


@pytest.mark.parametrize("app_env", ["development", "testing"])
def test_retain_raw_payload_when_enabled(
    record: KafkaRecord,
    error: LogValidationError,
    app_env: Literal["development", "testing"],
) -> None:
    factory = DeadLetterFactory(
        Settings(
            _env_file=None,
            app_env=app_env,
            dlq_store_raw_payload=True,
            max_log_payload_bytes=65536,
        )
    )

    event = factory.create(record, error)

    assert event.payload_retention == "retained"
    assert event.original_payload_base64 is not None
    assert event.original_key_base64 is not None

    assert b64decode(event.original_payload_base64) == record.payload
    assert b64decode(event.original_key_base64) == record.key


def test_prevent_raw_payload_retention_in_production(
    record: KafkaRecord,
    error: LogValidationError,
) -> None:
    factory = DeadLetterFactory(
        Settings(
            _env_file=None,
            app_env="production",
            dlq_store_raw_payload=True,
        )
    )

    event = factory.create(record, error)

    assert event.payload_retention == "metadata_only"
    assert event.original_payload_base64 is None
    assert event.original_key_base64 is None


def test_omit_oversized_payload(
    record: KafkaRecord,
    error: LogValidationError,
) -> None:
    factory = DeadLetterFactory(
        Settings(
            _env_file=None,
            app_env="testing",
            dlq_store_raw_payload=True,
            max_log_payload_bytes=100,
        )
    )

    oversized_record = replace(
        record,
        payload=b"x" * 101,
    )

    event = factory.create(oversized_record, error)

    assert event.payload_retention == "omitted_oversized"
    assert event.original_payload_base64 is None
    assert event.payload_size_bytes == 101


def test_handle_missing_payload(
    factory: DeadLetterFactory,
    record: KafkaRecord,
    error: LogValidationError,
) -> None:
    empty_record = replace(record, payload=None)

    event = factory.create(empty_record, error)

    assert event.payload_retention == "not_present"
    assert event.payload_sha256 is None
    assert event.payload_size_bytes is None


def test_failure_id_is_deterministic(
    factory: DeadLetterFactory,
    record: KafkaRecord,
    error: LogValidationError,
) -> None:
    first_event = factory.create(record, error)
    second_event = factory.create(record, error)

    assert first_event.failure_id == second_event.failure_id


def test_different_offsets_generate_different_failure_ids(
    factory: DeadLetterFactory,
    record: KafkaRecord,
    error: LogValidationError,
) -> None:
    first_event = factory.create(record, error)

    next_record = replace(
        record,
        offset=record.offset + 1,
    )

    second_event = factory.create(next_record, error)

    assert first_event.failure_id != second_event.failure_id

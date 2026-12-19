import json

import pytest

from ai_log_intelligence.config.settings import Settings
from ai_log_intelligence.domain.models.log_event import LogEvent
from ai_log_intelligence.exceptions.error_codes import ErrorCode
from ai_log_intelligence.exceptions.validation import LogValidationError
from ai_log_intelligence.messaging.kafka_record import KafkaRecord
from ai_log_intelligence.services.log_generator import LogEventGenerator
from ai_log_intelligence.services.log_processor import LogEventProcessor


@pytest.fixture
def processor() -> LogEventProcessor:
    settings = Settings(
        _env_file=None,
        app_env="testing",
        max_log_payload_bytes=65536,
    )

    return LogEventProcessor(settings)


@pytest.fixture
def valid_event() -> LogEvent:
    return LogEventGenerator().generate()


def make_record(payload: bytes | None) -> KafkaRecord:
    return KafkaRecord(
        topic="raw-logs",
        partition=1,
        offset=145,
        key=b"payment-service",
        payload=payload,
    )


def test_process_valid_event(
    processor: LogEventProcessor,
    valid_event: LogEvent,
) -> None:
    record = make_record(valid_event.model_dump_json().encode("utf-8"))

    result = processor.process(record)

    assert result == valid_event


@pytest.mark.parametrize("payload", [None, b""])
def test_reject_empty_payload(
    processor: LogEventProcessor,
    payload: bytes | None,
) -> None:
    with pytest.raises(LogValidationError) as exc:
        processor.process(make_record(payload))

    assert exc.value.error_code == ErrorCode.INVALID_JSON_PAYLOAD
    assert exc.value.details[0]["reason"] == "Payload is empty"


def test_reject_oversized_payload(
    processor: LogEventProcessor,
) -> None:
    payload = b"x" * 65537

    with pytest.raises(LogValidationError) as exc:
        processor.process(make_record(payload))

    assert exc.value.error_code == ErrorCode.PAYLOAD_TOO_LARGE
    assert exc.value.details[0]["actual_size"] == 65537
    assert exc.value.details[0]["max_size"] == 65536


def test_reject_invalid_utf8(
    processor: LogEventProcessor,
) -> None:
    with pytest.raises(LogValidationError) as exc:
        processor.process(make_record(b"\xff\xfe"))

    assert exc.value.error_code == ErrorCode.INVALID_JSON_PAYLOAD
    assert exc.value.details[0]["reason"] == "Invalid UTF-8 encoding"


def test_reject_invalid_json(
    processor: LogEventProcessor,
) -> None:
    payload = b'{"event_id":'

    with pytest.raises(LogValidationError) as exc:
        processor.process(make_record(payload))

    assert exc.value.error_code == ErrorCode.INVALID_JSON_PAYLOAD
    assert "line" in exc.value.details[0]
    assert "column" in exc.value.details[0]


@pytest.mark.parametrize(
    "payload",
    [
        b'{"service": "payment", "service": "order"}',
        b'{"amount": NaN}',
    ],
)
def test_reject_unsupported_json_values(
    processor: LogEventProcessor,
    payload: bytes,
) -> None:
    with pytest.raises(LogValidationError) as exc:
        processor.process(make_record(payload))

    assert exc.value.error_code == ErrorCode.INVALID_JSON_PAYLOAD


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("event_id", "invalid-uuid"),
        ("level", "UNKNOWN"),
    ],
)
def test_reject_invalid_field(
    processor: LogEventProcessor,
    valid_event: LogEvent,
    field: str,
    value: object,
) -> None:
    data = valid_event.model_dump(mode="json")
    data[field] = value

    payload = json.dumps(data).encode("utf-8")

    with pytest.raises(LogValidationError) as exc:
        processor.process(make_record(payload))

    assert exc.value.error_code == ErrorCode.SCHEMA_VALIDATION_FAILED

    assert any(detail["field"] == field for detail in exc.value.details)


def test_reject_missing_field(
    processor: LogEventProcessor,
    valid_event: LogEvent,
) -> None:
    data = valid_event.model_dump(mode="json")

    del data["event_id"]

    payload = json.dumps(data).encode("utf-8")

    with pytest.raises(LogValidationError) as exc:
        processor.process(make_record(payload))

    assert exc.value.error_code == ErrorCode.SCHEMA_VALIDATION_FAILED

    assert {
        "field": "event_id",
        "validation_type": "missing",
    } in exc.value.details


def test_validation_error_does_not_expose_sensitive_input(
    processor: LogEventProcessor,
    valid_event: LogEvent,
) -> None:
    data = valid_event.model_dump(mode="json")

    sensitive_key = "secret_key_test"
    sensitive_value = "sensitive_value_test"

    data[sensitive_key] = sensitive_value

    payload = json.dumps(data).encode("utf-8")

    with pytest.raises(LogValidationError) as exc:
        processor.process(make_record(payload))

    assert exc.value.error_code == ErrorCode.SCHEMA_VALIDATION_FAILED

    details = json.dumps(exc.value.details)

    assert sensitive_key not in details
    assert sensitive_value not in details
    assert sensitive_value not in str(exc.value)
    assert "unknown_field" in details


def test_reject_non_object_json(
    processor: LogEventProcessor,
) -> None:
    with pytest.raises(LogValidationError) as exc:
        processor.process(make_record(b"null"))

    assert exc.value.error_code == ErrorCode.SCHEMA_VALIDATION_FAILED

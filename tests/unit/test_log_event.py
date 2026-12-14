import json
from datetime import UTC

import pytest
from pydantic import ValidationError

from ai_log_intelligence.domain.models.log_event import LogEvent
from ai_log_intelligence.domain.models.log_level import LogLevel


@pytest.fixture
def valid_payload() -> dict[str, object]:
    return {
        "schema_version": "1.0",
        "event_id": "550e8400-e29b-41d4-a716-446655440000",
        "trace_id": "4bf92f3577b34da6a3ce929d0e0e4736",
        "timestamp": "2026-12-14T21:45:00+03:00",
        "service": "payment-service",
        "level": "ERROR",
        "message": "Database connection failed",
    }


def test_valid_log_event(
    valid_payload: dict[str, object],
) -> None:
    event = LogEvent.model_validate_json(json.dumps(valid_payload))

    assert event.service == "payment-service"
    assert event.level == LogLevel.ERROR
    assert event.timestamp.tzinfo == UTC
    assert event.timestamp.hour == 18

    restored_event = LogEvent.model_validate_json(event.model_dump_json())

    assert restored_event == event


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("schema_version", "2.0"),
        ("event_id", "invalid-uuid"),
        ("trace_id", "invalid-trace"),
        ("timestamp", "2026-12-14T18:45:00"),
        ("service", "Invalid Service"),
        ("level", "UNKNOWN"),
        ("message", "   "),
        ("unknown_field", "unexpected"),
    ],
)
def test_invalid_log_event(
    valid_payload: dict[str, object],
    field: str,
    value: object,
) -> None:
    valid_payload[field] = value

    with pytest.raises(ValidationError):
        LogEvent.model_validate_json(json.dumps(valid_payload))


def test_missing_event_id(
    valid_payload: dict[str, object],
) -> None:
    del valid_payload["event_id"]

    with pytest.raises(ValidationError):
        LogEvent.model_validate_json(json.dumps(valid_payload))

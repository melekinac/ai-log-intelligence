import json
from typing import Never

from pydantic import ValidationError

from ai_log_intelligence.config.settings import Settings
from ai_log_intelligence.domain.models.log_event import LogEvent
from ai_log_intelligence.exceptions.error_codes import ErrorCode
from ai_log_intelligence.exceptions.validation import LogValidationError
from ai_log_intelligence.messaging.kafka_record import KafkaRecord


def _reject_non_finite(value: str) -> Never:
    """Reject non-standard JSON numeric constants."""
    raise ValueError("Non-finite numeric value is not allowed.")


def _reject_duplicate_keys(
    pairs: list[tuple[str, object]],
) -> dict[str, object]:
    """Reject JSON objects containing duplicate keys."""

    result: dict[str, object] = {}

    for key, value in pairs:
        if key in result:
            raise ValueError("Duplicate JSON object key.")

        result[key] = value

    return result


class LogEventProcessor:
    """Validate incoming Kafka records and return domain events."""

    def __init__(self, settings: Settings) -> None:
        self._max_payload_bytes = settings.max_log_payload_bytes

    def process(self, record: KafkaRecord) -> LogEvent:
        """Decode and validate an incoming log event."""

        payload = record.payload

        if payload is None or not payload:
            raise LogValidationError(
                ErrorCode.INVALID_JSON_PAYLOAD,
                [{"reason": "Payload is empty"}],
            )

        if len(payload) > self._max_payload_bytes:
            raise LogValidationError(
                ErrorCode.PAYLOAD_TOO_LARGE,
                [
                    {
                        "reason": "Payload size limit exceeded",
                        "actual_size": len(payload),
                        "max_size": self._max_payload_bytes,
                    }
                ],
            )

        try:
            text = payload.decode("utf-8")

        except UnicodeDecodeError as exc:
            raise LogValidationError(
                ErrorCode.INVALID_JSON_PAYLOAD,
                [
                    {
                        "reason": "Invalid UTF-8 encoding",
                        "byte_position": exc.start,
                    }
                ],
            ) from None

        try:
            data = json.loads(
                text,
                parse_constant=_reject_non_finite,
                object_pairs_hook=_reject_duplicate_keys,
            )

        except json.JSONDecodeError as exc:
            raise LogValidationError(
                ErrorCode.INVALID_JSON_PAYLOAD,
                [
                    {
                        "reason": "Invalid JSON syntax",
                        "line": exc.lineno,
                        "column": exc.colno,
                        "position": exc.pos,
                    }
                ],
            ) from None

        except (ValueError, RecursionError):
            raise LogValidationError(
                ErrorCode.INVALID_JSON_PAYLOAD,
                [{"reason": "Unsupported JSON structure or value"}],
            ) from None

        try:
            return LogEvent.model_validate(data)

        except ValidationError as exc:
            raise LogValidationError(
                ErrorCode.SCHEMA_VALIDATION_FAILED,
                self._extract_validation_details(exc),
            ) from None

    @staticmethod
    def _extract_validation_details(
        exc: ValidationError,
    ) -> list[dict[str, str | int]]:
        """Extract validation metadata without exposing raw input."""

        details: list[dict[str, str | int]] = []

        for error in exc.errors(
            include_input=False,
            include_context=False,
            include_url=False,
        ):
            location = error["loc"]
            field = "$"

            if location:
                name = location[0]

                field = (
                    name
                    if isinstance(name, str) and name in LogEvent.model_fields
                    else "unknown_field"
                )

            details.append(
                {
                    "field": field,
                    "validation_type": error["type"],
                }
            )

        return details

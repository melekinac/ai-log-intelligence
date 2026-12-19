from base64 import b64encode
from datetime import UTC, datetime
from hashlib import sha256
from uuid import NAMESPACE_URL, uuid5

from ai_log_intelligence.config.settings import Settings
from ai_log_intelligence.domain.models.dead_letter_event import (
    DeadLetterError,
    DeadLetterEvent,
    DeadLetterSource,
    PayloadRetention,
)
from ai_log_intelligence.exceptions.validation import LogValidationError
from ai_log_intelligence.messaging.kafka_record import KafkaRecord


class DeadLetterFactory:
    """Build dead-letter events using a controlled retention policy."""

    def __init__(self, settings: Settings) -> None:
        self._settings = settings

    def create(
        self,
        record: KafkaRecord,
        error: LogValidationError,
    ) -> DeadLetterEvent:
        payload = record.payload
        key = record.key

        raw_retention_allowed = self._settings.dlq_store_raw_payload and self._settings.app_env in (
            "development",
            "testing",
        )

        payload_retention: PayloadRetention
        original_payload_base64: str | None = None
        original_key_base64: str | None = None

        if payload is None:
            payload_retention = "not_present"

        elif not raw_retention_allowed:
            payload_retention = "metadata_only"

        elif len(payload) + len(key or b"") > self._settings.max_log_payload_bytes:
            payload_retention = "omitted_oversized"

        else:
            payload_retention = "retained"

            original_payload_base64 = b64encode(payload).decode("ascii")

            if key is not None:
                original_key_base64 = b64encode(key).decode("ascii")

        failure_id = uuid5(
            NAMESPACE_URL,
            f"{record.topic}:{record.partition}:{record.offset}",
        )

        return DeadLetterEvent(
            schema_version="1.0",
            failure_id=failure_id,
            failed_at=datetime.now(UTC),
            source=DeadLetterSource(
                topic=record.topic,
                partition=record.partition,
                offset=record.offset,
            ),
            error=DeadLetterError(
                code=error.error_code.value,
                name=error.error_code.name,
                description=error.error_code.description,
                details=error.details,
            ),
            payload_size_bytes=(len(payload) if payload is not None else None),
            payload_sha256=(sha256(payload).hexdigest() if payload is not None else None),
            payload_retention=payload_retention,
            original_payload_base64=original_payload_base64,
            original_key_base64=original_key_base64,
        )

from ai_log_intelligence.exceptions.error_codes import ErrorCode


class KafkaPublishError(Exception):
    """Raised when Kafka delivery cannot be confirmed."""

    error_code: ErrorCode = ErrorCode.KAFKA_DELIVERY_FAILED

    def __init__(
        self,
        message: str,
        *,
        reason: str = "UNKNOWN",
    ) -> None:
        super().__init__(message)
        self.reason = reason


class DeadLetterPublishError(KafkaPublishError):
    """Raised when dead-letter delivery cannot be confirmed."""

    error_code = ErrorCode.DLQ_PUBLISH_FAILED


class KafkaConsumeError(Exception):
    """Raised when a Kafka message cannot be consumed."""

    error_code = ErrorCode.KAFKA_CONSUMPTION_FAILED


class KafkaCommitError(Exception):
    """Raised when an offset commit cannot be confirmed."""

    error_code = ErrorCode.KAFKA_OFFSET_COMMIT_FAILED

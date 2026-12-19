from ai_log_intelligence.exceptions.error_codes import ErrorCode


class LogValidationError(Exception):
    """Represents an invalid incoming log event."""

    def __init__(
        self,
        error_code: ErrorCode,
        details: list[dict[str, str | int]],
    ) -> None:
        super().__init__(error_code.description)

        self.error_code = error_code
        self.details = details

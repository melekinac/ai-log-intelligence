import json
import logging
from datetime import UTC, datetime

from ai_log_intelligence.config.settings import Settings
from ai_log_intelligence.exceptions.error_codes import ErrorCode


class JsonFormatter(logging.Formatter):
    CONTEXT_FIELDS = (
        "operation",
        "status",
        "event_id",
        "trace_id",
        "duration_ms",
        "error",
        "context",
    )

    def __init__(self, settings: Settings) -> None:
        super().__init__()
        self._settings = settings

    def format(self, record: logging.LogRecord) -> str:
        log_entry: dict[str, object] = {
            "timestamp": datetime.fromtimestamp(
                record.created,
                tz=UTC,
            ).isoformat(timespec="milliseconds"),
            "level": record.levelname,
            "application": self._settings.app_name,
            "environment": self._settings.app_env,
            "component": record.name,
            "message": record.getMessage(),
            "source": {
                "module": record.module,
                "function": record.funcName,
                "line": record.lineno,
            },
        }

        for field in self.CONTEXT_FIELDS:
            if field in record.__dict__:
                log_entry[field] = record.__dict__[field]

        if record.exc_info and "error" not in log_entry:
            exception_type = record.exc_info[0]

            log_entry["error"] = {
                "code": ErrorCode.UNEXPECTED_ERROR,
                "type": (exception_type.__name__ if exception_type else "UnknownError"),
            }

        return json.dumps(
            log_entry,
            ensure_ascii=False,
        )


def configure_logging(settings: Settings) -> None:

    handler = logging.StreamHandler()
    handler.setFormatter(JsonFormatter(settings))

    logging.basicConfig(
        level=settings.log_level,
        handlers=[handler],
        force=True,
    )

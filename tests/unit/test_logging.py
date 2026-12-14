import json
import logging
import sys

from ai_log_intelligence.config.logging import JsonFormatter
from ai_log_intelligence.config.settings import Settings
from ai_log_intelligence.exceptions.error_codes import ErrorCode


def test_structured_error_log() -> None:
    settings = Settings(
        _env_file=None,
        app_env="testing",
    )

    formatter = JsonFormatter(settings)
    logger = logging.getLogger("log_processor")

    record = logger.makeRecord(
        name="log_processor",
        level=logging.ERROR,
        fn=__file__,
        lno=1,
        msg="Invalid JSON payload",
        args=(),
        exc_info=None,
        extra={
            "operation": "deserialize_event",
            "status": "failed",
            "duration_ms": 1.24,
            "error": {
                "code": ErrorCode.INVALID_JSON_PAYLOAD,
                "type": "JSONDecodeError",
                "retryable": False,
            },
            "context": {
                "topic": "raw-logs",
                "partition": 2,
                "offset": 145,
            },
        },
    )

    result = json.loads(formatter.format(record))

    assert result["level"] == "ERROR"
    assert result["environment"] == "testing"
    assert result["component"] == "log_processor"
    assert result["status"] == "failed"
    assert result["error"]["code"] == ErrorCode.INVALID_JSON_PAYLOAD
    assert result["error"]["retryable"] is False
    assert result["context"]["offset"] == 145
    assert result["duration_ms"] == 1.24


def test_successful_log_has_no_error() -> None:
    formatter = JsonFormatter(Settings(_env_file=None))

    record = logging.LogRecord(
        name="application",
        level=logging.INFO,
        pathname=__file__,
        lineno=10,
        msg="Application started",
        args=(),
        exc_info=None,
    )

    result = json.loads(formatter.format(record))

    assert result["level"] == "INFO"
    assert result["message"] == "Application started"
    assert result["timestamp"].endswith("+00:00")
    assert result["source"]["line"] == 10
    assert "error" not in result


def test_unexpected_exception_has_error_code() -> None:
    formatter = JsonFormatter(Settings(_env_file=None))

    try:
        raise ValueError("Unexpected processing error")
    except ValueError:
        record = logging.LogRecord(
            name="log_processor",
            level=logging.ERROR,
            pathname=__file__,
            lineno=20,
            msg="Processing failed",
            args=(),
            exc_info=sys.exc_info(),
        )

    result = json.loads(formatter.format(record))

    assert result["error"]["code"] == ErrorCode.UNEXPECTED_ERROR
    assert result["error"]["type"] == "ValueError"

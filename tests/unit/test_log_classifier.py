import pytest

from ai_log_intelligence.domain.models.log_classification import (
    ErrorCategory,
)
from ai_log_intelligence.domain.models.log_event import LogEvent
from ai_log_intelligence.services.log_classifier import LogClassifier
from ai_log_intelligence.services.log_generator import LogEventGenerator


@pytest.mark.parametrize(
    ("level", "message", "expected_category"),
    [
        (
            "ERROR",
            "Database connection failed",
            ErrorCategory.DATABASE,
        ),
        (
            "ERROR",
            "Request timed out",
            ErrorCategory.TIMEOUT,
        ),
        (
            "ERROR",
            "Connection refused",
            ErrorCategory.NETWORK,
        ),
        (
            "ERROR",
            "Invalid authentication token",
            ErrorCategory.AUTHENTICATION,
        ),
        (
            "CRITICAL",
            "Out of memory",
            ErrorCategory.RESOURCE,
        ),
        (
            "ERROR",
            "Unhandled exception",
            ErrorCategory.APPLICATION,
        ),
        (
            "ERROR",
            "Unexpected transaction state",
            ErrorCategory.UNKNOWN,
        ),
        (
            "INFO",
            "Payment completed successfully",
            ErrorCategory.NON_ERROR,
        ),
        (
            "DEBUG",
            "Database connection details",
            ErrorCategory.NON_ERROR,
        ),
        (
            "ERROR",
            "Database connection timeout",
            ErrorCategory.DATABASE,
        ),
        (
            "WARNING",
            "Network unreachable",
            ErrorCategory.NETWORK,
        ),
        (
            "CRITICAL",
            "DISK FULL",
            ErrorCategory.RESOURCE,
        ),
    ],
)
def test_log_classification(
    level,
    message,
    expected_category,
):
    payload = LogEventGenerator().generate().model_dump(mode="json")

    payload["level"] = level
    payload["message"] = message

    event = LogEvent.model_validate(payload)

    result = LogClassifier().classify(event)

    assert result.category == expected_category
    assert result.classifier_version == "1.0"


def test_classification_returns_rule_id():
    payload = LogEventGenerator().generate().model_dump(mode="json")

    payload["level"] = "ERROR"
    payload["message"] = "Database connection failed"

    result = LogClassifier().classify(LogEvent.model_validate(payload))

    assert result.rule_id == "CLS-003"

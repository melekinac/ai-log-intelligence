import re
from dataclasses import dataclass

from ai_log_intelligence.domain.models.log_classification import (
    ErrorCategory,
    LogClassification,
)
from ai_log_intelligence.domain.models.log_event import LogEvent


@dataclass(frozen=True, slots=True)
class ClassificationRule:
    rule_id: str
    category: ErrorCategory
    pattern: re.Pattern[str]


RULES: tuple[ClassificationRule, ...] = (
    ClassificationRule(
        rule_id="CLS-001",
        category=ErrorCategory.AUTHENTICATION,
        pattern=re.compile(
            r"\b(unauthorized|forbidden|authentication failed|"
            r"access denied|invalid token|expired token|"
            r"invalid authentication token)\b",
            re.IGNORECASE,
        ),
    ),
    ClassificationRule(
        rule_id="CLS-002",
        category=ErrorCategory.RESOURCE,
        pattern=re.compile(
            r"\b(out of memory|memoryerror|disk full|"
            r"no space left on device|resource exhausted)\b",
            re.IGNORECASE,
        ),
    ),
    ClassificationRule(
        rule_id="CLS-003",
        category=ErrorCategory.DATABASE,
        pattern=re.compile(
            r"\b(database|postgresql|postgres|oracle|sqlstate|deadlock)\b",
            re.IGNORECASE,
        ),
    ),
    ClassificationRule(
        rule_id="CLS-004",
        category=ErrorCategory.TIMEOUT,
        pattern=re.compile(
            r"\b(timeout|timed out|deadline exceeded)\b",
            re.IGNORECASE,
        ),
    ),
    ClassificationRule(
        rule_id="CLS-005",
        category=ErrorCategory.NETWORK,
        pattern=re.compile(
            r"\b(connection refused|connection reset|"
            r"network unreachable|dns failure|"
            r"connection failed|broken pipe)\b",
            re.IGNORECASE,
        ),
    ),
    ClassificationRule(
        rule_id="CLS-006",
        category=ErrorCategory.APPLICATION,
        pattern=re.compile(
            r"\b(unhandled exception|internal server error|"
            r"nullpointerexception|typeerror|valueerror|"
            r"runtimeerror)\b",
            re.IGNORECASE,
        ),
    ),
)


class LogClassifier:
    """Classify log events using deterministic, ordered rules."""

    def classify(self, event: LogEvent) -> LogClassification:
        if event.level not in ("WARNING", "ERROR", "CRITICAL"):
            return LogClassification(
                category=ErrorCategory.NON_ERROR,
                rule_id=None,
            )

        for rule in RULES:
            if rule.pattern.search(event.message):
                return LogClassification(
                    category=rule.category,
                    rule_id=rule.rule_id,
                )

        return LogClassification(
            category=ErrorCategory.UNKNOWN,
            rule_id=None,
        )

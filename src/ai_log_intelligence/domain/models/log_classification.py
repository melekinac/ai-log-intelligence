from dataclasses import dataclass
from enum import StrEnum


class ErrorCategory(StrEnum):
    DATABASE = "DATABASE"
    NETWORK = "NETWORK"
    TIMEOUT = "TIMEOUT"
    AUTHENTICATION = "AUTHENTICATION"
    RESOURCE = "RESOURCE"
    APPLICATION = "APPLICATION"
    UNKNOWN = "UNKNOWN"
    NON_ERROR = "NON_ERROR"


@dataclass(frozen=True, slots=True)
class LogClassification:
    category: ErrorCategory
    rule_id: str | None
    classifier_version: str = "1.0"

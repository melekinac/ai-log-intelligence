from datetime import UTC, datetime
from random import Random
from typing import Final
from uuid import uuid4

from ai_log_intelligence.domain.models.log_event import LogEvent
from ai_log_intelligence.domain.models.log_level import LogLevel

LOG_TEMPLATES: Final[tuple[tuple[str, LogLevel, str], ...]] = (
    (
        "payment-service",
        LogLevel.INFO,
        "Payment completed successfully",
    ),
    (
        "payment-service",
        LogLevel.ERROR,
        "Database connection failed",
    ),
    (
        "auth-service",
        LogLevel.INFO,
        "User authenticated successfully",
    ),
    (
        "auth-service",
        LogLevel.WARNING,
        "Invalid access token",
    ),
    (
        "order-service",
        LogLevel.INFO,
        "Order created successfully",
    ),
    (
        "order-service",
        LogLevel.ERROR,
        "Upstream service request timed out",
    ),
    (
        "inventory-service",
        LogLevel.WARNING,
        "Stock quantity is below threshold",
    ),
    (
        "inventory-service",
        LogLevel.CRITICAL,
        "Inventory synchronization failed",
    ),
)


class LogEventGenerator:
    def __init__(
        self,
        random_source: Random | None = None,
    ) -> None:
        self._random = random_source if random_source is not None else Random()

    def generate(self) -> LogEvent:

        service, level, message = self._random.choice(LOG_TEMPLATES)

        return LogEvent(
            schema_version="1.0",
            event_id=uuid4(),
            trace_id=uuid4().hex,
            timestamp=datetime.now(UTC),
            service=service,
            level=level,
            message=message,
        )

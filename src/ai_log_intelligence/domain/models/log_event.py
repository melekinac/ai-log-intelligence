from datetime import UTC, datetime
from typing import Literal
from uuid import UUID

from pydantic import AwareDatetime, BaseModel, ConfigDict, Field, field_validator

from ai_log_intelligence.domain.models.log_level import LogLevel


class LogEvent(BaseModel):
    model_config = ConfigDict(
        extra="forbid",
        frozen=True,
        hide_input_in_errors=True,
    )

    schema_version: Literal["1.0"]

    event_id: UUID

    trace_id: str | None = Field(
        default=None,
        pattern=r"^[0-9a-f]{32}$",
    )

    timestamp: AwareDatetime

    service: str = Field(
        min_length=1,
        max_length=64,
        pattern=r"^[a-z][a-z0-9]*(?:[-_.][a-z0-9]+)*$",
    )

    level: LogLevel

    message: str = Field(
        min_length=1,
        max_length=4096,
        pattern=r"\S",
    )

    @field_validator("timestamp")
    @classmethod
    def normalize_timestamp(cls, value: datetime) -> datetime:

        return value.astimezone(UTC)

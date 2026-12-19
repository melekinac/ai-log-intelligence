from datetime import datetime
from typing import Literal
from uuid import UUID

from pydantic import BaseModel, ConfigDict

type PayloadRetention = Literal[
    "not_present",
    "metadata_only",
    "omitted_oversized",
    "retained",
]


class DeadLetterSource(BaseModel):
    """Original Kafka record coordinates."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    topic: str
    partition: int
    offset: int


class DeadLetterError(BaseModel):
    """Structured failure metadata."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    code: str
    name: str
    description: str
    details: list[dict[str, str | int]]


class DeadLetterEvent(BaseModel):
    """Versioned contract for rejected Kafka records."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    schema_version: Literal["1.0"]
    failure_id: UUID
    failed_at: datetime

    source: DeadLetterSource
    error: DeadLetterError

    payload_size_bytes: int | None
    payload_sha256: str | None
    payload_retention: PayloadRetention

    original_payload_base64: str | None = None
    original_key_base64: str | None = None

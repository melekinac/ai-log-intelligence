from dataclasses import dataclass


@dataclass(frozen=True, slots=True)
class KafkaRecord:
    """Immutable representation of an incoming Kafka record."""

    topic: str
    partition: int
    offset: int
    key: bytes | None
    payload: bytes | None

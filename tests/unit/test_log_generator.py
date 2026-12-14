from datetime import UTC
from random import Random
from uuid import UUID

from ai_log_intelligence.domain.models.log_event import LogEvent
from ai_log_intelligence.services.log_generator import LogEventGenerator


def test_generate_returns_valid_log_event() -> None:
    generator = LogEventGenerator()

    event = generator.generate()

    assert isinstance(event, LogEvent)
    assert isinstance(event.event_id, UUID)
    assert event.timestamp.tzinfo == UTC
    assert event.schema_version == "1.0"


def test_generated_event_ids_are_unique() -> None:
    generator = LogEventGenerator()

    event_ids = {generator.generate().event_id for _ in range(100)}

    assert len(event_ids) == 100


def test_generator_supports_deterministic_selection() -> None:
    first_generator = LogEventGenerator(Random(42))
    second_generator = LogEventGenerator(Random(42))

    first_event = first_generator.generate()
    second_event = second_generator.generate()

    assert first_event.service == second_event.service
    assert first_event.level == second_event.level
    assert first_event.message == second_event.message

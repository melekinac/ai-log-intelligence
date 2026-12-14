import pytest
from pydantic import ValidationError

from ai_log_intelligence.config.settings import Settings


def test_settings_load_from_environment(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv(
        "ALI_KAFKA_BOOTSTRAP_SERVERS",
        "kafka:9092",
    )

    settings = Settings(_env_file=None)

    assert settings.kafka_bootstrap_servers == "kafka:9092"


def test_settings_reject_invalid_timeout(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv(
        "ALI_KAFKA_MESSAGE_TIMEOUT_MS",
        "-500",
    )

    with pytest.raises(ValidationError):
        Settings(_env_file=None)

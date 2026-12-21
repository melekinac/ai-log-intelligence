from unittest.mock import MagicMock

import pytest

from ai_log_intelligence.config.settings import Settings
from ai_log_intelligence.llm.ollama_provider import OllamaProvider
from ai_log_intelligence.llm.provider import (
    ChatMessage,
    LLMProviderError,
)


def mock_connection(
    monkeypatch: pytest.MonkeyPatch,
    status: int,
    body: bytes,
) -> MagicMock:
    connection = MagicMock()
    response = connection.getresponse.return_value

    response.status = status
    response.read.return_value = body

    monkeypatch.setattr(
        "ai_log_intelligence.llm.ollama_provider.HTTPConnection",
        MagicMock(return_value=connection),
    )

    return connection


def test_provider_returns_assistant_message(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    connection = mock_connection(
        monkeypatch,
        200,
        b'{"done":true,"message":{"role":"assistant","content":"READY"}}',
    )

    provider = OllamaProvider(Settings(_env_file=None))

    result = provider.chat([ChatMessage(role="user", content="Hello")])

    assert result.content == "READY"

    connection.close.assert_called_once()


def test_provider_handles_http_failure(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    connection = mock_connection(
        monkeypatch,
        500,
        b'{"error":"Inference failed"}',
    )

    provider = OllamaProvider(Settings(_env_file=None))

    with pytest.raises(LLMProviderError):
        provider.chat([ChatMessage(role="user", content="Hello")])

    connection.close.assert_called_once()


def test_provider_rejects_invalid_response(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    mock_connection(
        monkeypatch,
        200,
        b"invalid-json",
    )

    provider = OllamaProvider(Settings(_env_file=None))

    with pytest.raises(LLMProviderError):
        provider.chat([ChatMessage(role="user", content="Hello")])

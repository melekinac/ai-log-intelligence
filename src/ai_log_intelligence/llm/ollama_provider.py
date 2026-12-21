import json
from collections.abc import Sequence
from http.client import HTTPConnection, HTTPException

from pydantic import BaseModel, ValidationError

from ai_log_intelligence.config.settings import Settings
from ai_log_intelligence.llm.provider import (
    ChatMessage,
    LLMProviderError,
    ToolDefinition,
)

MAX_RESPONSE_BYTES = 1_048_576


class OllamaResponse(BaseModel):
    message: ChatMessage
    done: bool
    done_reason: str | None = None


class OllamaProvider:
    """Local Ollama implementation of the LLM provider interface."""

    def __init__(self, settings: Settings) -> None:
        self._model = settings.ollama_model
        self._port = settings.ollama_port
        self._timeout = settings.ollama_timeout_seconds

    def chat(
        self,
        messages: Sequence[ChatMessage],
        tools: Sequence[ToolDefinition] = (),
    ) -> ChatMessage:
        payload = {
            "model": self._model,
            "messages": [message.model_dump(exclude_none=True) for message in messages],
            "tools": [tool.model_dump(exclude_none=True) for tool in tools],
            "stream": False,
            "think": bool(tools),
            "keep_alive": "1m",
            "options": {
                "temperature": 0,
                "num_ctx": 2048,
                "num_predict": 768,
            },
        }

        connection = HTTPConnection(
            host="127.0.0.1",
            port=self._port,
            timeout=self._timeout,
        )

        try:
            connection.request(
                method="POST",
                url="/api/chat",
                body=json.dumps(payload).encode("utf-8"),
                headers={
                    "Content-Type": "application/json",
                },
            )

            response = connection.getresponse()

            if response.status != 200:
                raise LLMProviderError(f"Ollama returned HTTP {response.status}.")

            body = response.read(MAX_RESPONSE_BYTES + 1)

            if len(body) > MAX_RESPONSE_BYTES:
                raise LLMProviderError("Ollama response exceeds the allowed size.")

            result = OllamaResponse.model_validate_json(body)

            if not result.done or result.done_reason == "length":
                raise LLMProviderError("Ollama response is incomplete.")

            if result.message.role != "assistant":
                raise LLMProviderError("Unexpected message role from Ollama.")

            return result.message

        except (OSError, HTTPException, ValidationError) as exc:
            raise LLMProviderError("Ollama inference request failed.") from exc

        finally:
            connection.close()

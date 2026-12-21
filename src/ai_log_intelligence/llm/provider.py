from collections.abc import Sequence
from typing import Literal, Protocol

from pydantic import BaseModel


class LLMProviderError(RuntimeError):
    """Raised when an LLM provider cannot complete a request."""


class FunctionCall(BaseModel):
    name: str
    arguments: dict[str, object]


class ToolCall(BaseModel):
    type: Literal["function"] = "function"
    function: FunctionCall


class FunctionDefinition(BaseModel):
    name: str
    description: str
    parameters: dict[str, object]


class ToolDefinition(BaseModel):
    type: Literal["function"] = "function"
    function: FunctionDefinition


class ChatMessage(BaseModel):
    role: Literal["system", "user", "assistant", "tool"]
    content: str = ""
    tool_calls: list[ToolCall] | None = None
    tool_name: str | None = None
    thinking: str | None = None


class LLMProvider(Protocol):
    """Provider-independent interface for conversational models."""

    def chat(
        self,
        messages: Sequence[ChatMessage],
        tools: Sequence[ToolDefinition] = (),
    ) -> ChatMessage: ...

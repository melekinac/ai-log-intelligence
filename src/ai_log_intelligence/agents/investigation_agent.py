import json
import logging
from dataclasses import dataclass

from ai_log_intelligence.agents.tools import (
    TOOL_DEFINITIONS,
    InvestigationTools,
)
from ai_log_intelligence.domain.models.anomaly_incident import (
    AnomalyIncident,
)
from ai_log_intelligence.llm.provider import (
    ChatMessage,
    LLMProvider,
)

logger = logging.getLogger(__name__)

MAX_ROUNDS = 4
MAX_TOOL_CALLS = 4

TOOL_SELECTION_PROMPT = (
    "You are an incident investigation agent. "
    "Select and call an available function tool now. "
    "Use an empty JSON object for its arguments. "
    "Do not answer with plain text."
)

REPORT_PROMPT = (
    "You are a log incident analyst. "
    "Use the provided incident and database evidence. "
    "Describe the likely cause, supporting evidence, "
    "and recommended next steps. "
    "Do not invent facts. "
    "Root cause is a hypothesis, not a confirmed fact. "
    "Write a concise English report under 120 words."
)


class InvestigationError(RuntimeError):
    """Raised when an investigation cannot be completed."""


@dataclass(frozen=True, slots=True)
class InvestigationResult:
    report: str
    evidence: dict[str, dict[str, object]]


class InvestigationAgent:
    """Bounded tool-calling agent for anomaly investigation."""

    def __init__(
        self,
        provider: LLMProvider,
        tools: InvestigationTools,
    ) -> None:
        self._provider = provider
        self._tools = tools

    def investigate(
        self,
        incident: AnomalyIncident,
    ) -> InvestigationResult:
        evidence: dict[str, dict[str, object]] = {}

        required_tools = {tool.function.name for tool in TOOL_DEFINITIONS}

        tool_count = 0

        for round_index in range(MAX_ROUNDS):
            available_tools = tuple(
                tool for tool in TOOL_DEFINITIONS if tool.function.name not in evidence
            )

            if not available_tools:
                break

            context = {
                "incident": incident.to_context(),
                "collected_evidence": evidence,
                "remaining_tools": [tool.function.name for tool in available_tools],
            }

            response = self._provider.chat(
                messages=[
                    ChatMessage(
                        role="system",
                        content=TOOL_SELECTION_PROMPT,
                    ),
                    ChatMessage(
                        role="user",
                        content=json.dumps(context),
                    ),
                ],
                tools=available_tools,
            )

            calls = response.tool_calls or []

            logger.info(
                "Investigation tool selection completed",
                extra={
                    "operation": "select_tool",
                    "status": "success" if calls else "no_tool",
                    "context": {
                        "round": round_index + 1,
                        "tool_calls": [call.function.name for call in calls],
                        "remaining_tools": sorted(required_tools - evidence.keys()),
                        "has_text_response": bool(response.content.strip()),
                    },
                },
            )

            tool_count += len(calls)

            if tool_count > MAX_TOOL_CALLS:
                raise InvestigationError("Tool call limit exceeded.")

            for call in calls:
                name = call.function.name
                arguments = call.function.arguments

                if name not in required_tools:
                    raise InvestigationError("Unknown investigation tool.")

                if name in evidence and not arguments:
                    continue

                evidence[name] = self._tools.execute(
                    name,
                    arguments,
                )

        missing_tools = required_tools - evidence.keys()

        if missing_tools:
            raise InvestigationError(
                "Missing investigation evidence: " + ", ".join(sorted(missing_tools))
            )

        report_response = self._provider.chat(
            messages=[
                ChatMessage(
                    role="system",
                    content=REPORT_PROMPT,
                ),
                ChatMessage(
                    role="user",
                    content=json.dumps(
                        {
                            "incident": incident.to_context(),
                            "evidence": evidence,
                        }
                    ),
                ),
            ]
        )

        if report_response.tool_calls or not report_response.content.strip():
            raise InvestigationError("Model did not generate a valid report.")

        return InvestigationResult(
            report=report_response.content.strip(),
            evidence=evidence,
        )

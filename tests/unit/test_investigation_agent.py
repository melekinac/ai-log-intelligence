from collections.abc import Sequence
from datetime import UTC, datetime

import pytest

from ai_log_intelligence.agents.investigation_agent import (
    InvestigationAgent,
    InvestigationError,
)
from ai_log_intelligence.agents.tools import (
    InvestigationTools,
    ToolExecutionError,
)
from ai_log_intelligence.domain.models.anomaly_incident import (
    AnomalyIncident,
)
from ai_log_intelligence.llm.provider import (
    ChatMessage,
    FunctionCall,
    ToolCall,
    ToolDefinition,
)


class FakeProvider:
    def __init__(
        self,
        responses: list[ChatMessage],
    ) -> None:
        self.responses = responses
        self.available_tools: list[list[str]] = []

    def chat(
        self,
        messages: Sequence[ChatMessage],
        tools: Sequence[ToolDefinition] = (),
    ) -> ChatMessage:
        self.available_tools.append([tool.function.name for tool in tools])

        return self.responses.pop(0)


class FakeEvidenceSource:
    def __init__(self) -> None:
        self.calls: list[str] = []

    def get_error_breakdown(
        self,
        incident: AnomalyIncident,
    ) -> dict[str, object]:
        self.calls.append("get_error_breakdown")

        return {
            "categories": [
                {
                    "category": "DATABASE",
                    "error_count": 38,
                    "critical_count": 10,
                }
            ]
        }

    def get_previous_summary(
        self,
        incident: AnomalyIncident,
    ) -> dict[str, object]:
        self.calls.append("get_previous_summary")

        return {
            "log_count": 50,
            "error_count": 2,
            "error_rate": 0.04,
        }


@pytest.fixture
def incident() -> AnomalyIncident:
    return AnomalyIncident(
        service="payment-service",
        window_start=datetime(2026, 12, 21, 18, 15, tzinfo=UTC),
        log_count=50,
        error_count=38,
        decision_score=-0.004,
        model_version="iforest-v2",
    )


def tool_response(
    name: str,
    arguments: dict[str, object] | None = None,
) -> ChatMessage:
    return ChatMessage(
        role="assistant",
        tool_calls=[
            ToolCall(
                function=FunctionCall(
                    name=name,
                    arguments=arguments or {},
                )
            )
        ],
    )


def test_agent_collects_evidence_and_generates_report(
    incident: AnomalyIncident,
) -> None:
    provider = FakeProvider(
        [
            tool_response("get_previous_summary"),
            tool_response("get_error_breakdown"),
            ChatMessage(
                role="assistant",
                content="Likely database issue.",
            ),
        ]
    )

    source = FakeEvidenceSource()

    agent = InvestigationAgent(
        provider,
        InvestigationTools(source, incident),
    )

    result = agent.investigate(incident)

    assert result.report == "Likely database issue."

    assert source.calls == [
        "get_previous_summary",
        "get_error_breakdown",
    ]

    assert set(result.evidence) == {
        "get_error_breakdown",
        "get_previous_summary",
    }

    assert provider.available_tools[1] == ["get_error_breakdown"]

    assert provider.available_tools[2] == []


def test_agent_rejects_unknown_tool(
    incident: AnomalyIncident,
) -> None:
    provider = FakeProvider([tool_response("execute_sql")])

    source = FakeEvidenceSource()

    agent = InvestigationAgent(
        provider,
        InvestigationTools(source, incident),
    )

    with pytest.raises(InvestigationError):
        agent.investigate(incident)

    assert source.calls == []


def test_tools_reject_unexpected_arguments(
    incident: AnomalyIncident,
) -> None:
    source = FakeEvidenceSource()

    tools = InvestigationTools(source, incident)

    with pytest.raises(ToolExecutionError):
        tools.execute(
            "get_error_breakdown",
            {"service": "another-service"},
        )

    assert source.calls == []


def test_agent_rejects_report_without_evidence(
    incident: AnomalyIncident,
) -> None:
    provider = FakeProvider(
        [
            ChatMessage(
                role="assistant",
                content="Unverified incident report.",
            )
            for _ in range(4)
        ]
    )

    agent = InvestigationAgent(
        provider,
        InvestigationTools(
            FakeEvidenceSource(),
            incident,
        ),
    )

    with pytest.raises(InvestigationError):
        agent.investigate(incident)

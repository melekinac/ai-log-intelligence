from typing import Protocol

from ai_log_intelligence.domain.models.anomaly_incident import (
    AnomalyIncident,
)
from ai_log_intelligence.llm.provider import (
    FunctionDefinition,
    ToolDefinition,
)


class EvidenceSource(Protocol):
    def get_error_breakdown(
        self,
        incident: AnomalyIncident,
    ) -> dict[str, object]: ...

    def get_previous_summary(
        self,
        incident: AnomalyIncident,
    ) -> dict[str, object]: ...


class ToolExecutionError(RuntimeError):
    """Raised when an investigation tool cannot be executed."""


TOOL_DEFINITIONS = (
    ToolDefinition(
        function=FunctionDefinition(
            name="get_error_breakdown",
            description=(
                "Return error categories and critical error counts "
                "for the current anomalous window."
            ),
            parameters={
                "type": "object",
                "properties": {},
                "required": [],
                "additionalProperties": False,
            },
        ),
    ),
    ToolDefinition(
        function=FunctionDefinition(
            name="get_previous_summary",
            description=("Return log count and error rate from the 30 minutes before the anomaly."),
            parameters={
                "type": "object",
                "properties": {},
                "required": [],
                "additionalProperties": False,
            },
        ),
    ),
)


class InvestigationTools:
    """Allowlisted tools scoped to one anomaly incident."""

    def __init__(
        self,
        source: EvidenceSource,
        incident: AnomalyIncident,
    ) -> None:
        self._source = source
        self._incident = incident

    def execute(
        self,
        name: str,
        arguments: dict[str, object],
    ) -> dict[str, object]:
        if arguments:
            raise ToolExecutionError("Investigation tools do not accept arguments.")

        if name == "get_error_breakdown":
            return self._source.get_error_breakdown(self._incident)

        if name == "get_previous_summary":
            return self._source.get_previous_summary(self._incident)

        raise ToolExecutionError("Requested tool is not allowed.")

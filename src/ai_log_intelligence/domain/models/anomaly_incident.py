from dataclasses import dataclass
from datetime import datetime


@dataclass(frozen=True, slots=True)
class AnomalyIncident:
    """An anomalous log window selected for investigation."""

    service: str
    window_start: datetime
    log_count: int
    error_count: int
    decision_score: float
    model_version: str

    def to_context(self) -> dict[str, object]:
        return {
            "service": self.service,
            "window_start": self.window_start.isoformat(),
            "log_count": self.log_count,
            "error_count": self.error_count,
            "error_rate": round(self.error_count / self.log_count, 4) if self.log_count else 0.0,
            "decision_score": self.decision_score,
            "model_version": self.model_version,
        }

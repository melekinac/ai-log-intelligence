from dataclasses import dataclass


@dataclass(frozen=True, slots=True)
class WindowFeatures:
    """Aggregated features for a five-minute log window."""

    log_count: int
    error_count: int
    warning_count: int
    critical_count: int

    def __post_init__(self) -> None:
        if self.log_count <= 0:
            raise ValueError("Log count must be positive.")

        if not 0 <= self.critical_count <= self.error_count:
            raise ValueError("Invalid critical count.")

        if self.warning_count < 0:
            raise ValueError("Invalid warning count.")

        if self.error_count + self.warning_count > self.log_count:
            raise ValueError("Invalid event counts.")

    @property
    def error_rate(self) -> float:
        return self.error_count / self.log_count

    @property
    def warning_rate(self) -> float:
        return self.warning_count / self.log_count

    @property
    def critical_rate(self) -> float:
        return self.critical_count / self.log_count

    def to_vector(self) -> list[float]:
        return [
            float(self.log_count),
            self.error_rate,
            self.warning_rate,
            self.critical_rate,
        ]

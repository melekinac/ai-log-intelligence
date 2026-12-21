from random import Random
from typing import Literal

from ai_log_intelligence.ml.features import WindowFeatures

type Scenario = Literal[
    "normal",
    "error_spike",
    "traffic_spike",
]


SERVICE_BASELINES: dict[str, int] = {
    "auth-service": 90,
    "order-service": 70,
    "inventory-service": 60,
    "payment-service": 50,
}


def generate_windows(
    service: str,
    count: int,
    seed: int,
    scenario: Scenario = "normal",
) -> list[WindowFeatures]:
    rng = Random(seed)

    baseline = SERVICE_BASELINES[service]

    windows: list[WindowFeatures] = []

    for _ in range(count):
        log_count = max(
            1,
            round(rng.gauss(baseline, baseline * 0.12)),
        )

        error_rate = rng.uniform(0.01, 0.06)
        warning_rate = rng.uniform(0.02, 0.12)

        if scenario == "error_spike":
            error_rate = rng.uniform(0.35, 0.75)

        elif scenario == "traffic_spike":
            log_count = round(log_count * rng.uniform(3, 6))

        error_count = round(log_count * error_rate)
        warning_count = round(log_count * warning_rate)

        critical_count = round(error_count * rng.uniform(0, 0.15))

        windows.append(
            WindowFeatures(
                log_count=log_count,
                error_count=error_count,
                warning_count=warning_count,
                critical_count=critical_count,
            )
        )

    return windows

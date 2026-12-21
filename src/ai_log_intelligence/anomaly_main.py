import argparse
import logging
from pathlib import Path

import psycopg

from ai_log_intelligence.config.logging import configure_logging
from ai_log_intelligence.config.settings import Settings
from ai_log_intelligence.ml.anomaly_detector import (
    MODEL_VERSION,
    AnomalyDetector,
)
from ai_log_intelligence.ml.synthetic_dataset import SERVICE_BASELINES
from ai_log_intelligence.persistence.postgres_anomaly_repository import (
    PostgresAnomalyRepository,
)

logger = logging.getLogger(__name__)


def main() -> int:
    parser = argparse.ArgumentParser(description="Detect anomalies in persisted log windows.")

    parser.add_argument(
        "--lookback-hours",
        type=int,
        default=168,
    )

    args = parser.parse_args()

    if args.lookback_hours <= 0:
        parser.error("Lookback hours must be positive.")

    settings = Settings()
    configure_logging(settings)

    password = settings.postgres_password

    if password is None:
        raise RuntimeError("PostgreSQL password is missing.")

    models = {
        service: AnomalyDetector.load(Path(f"artifacts/models/{service}-{MODEL_VERSION}.joblib"))
        for service in SERVICE_BASELINES
    }

    analyzed_count = 0
    anomaly_count = 0
    skipped_count = 0

    with psycopg.connect(
        host=settings.postgres_host,
        port=settings.postgres_port,
        dbname=settings.postgres_db,
        user=settings.postgres_user,
        password=password.get_secret_value(),
        connect_timeout=5,
        autocommit=True,
    ) as connection:
        repository = PostgresAnomalyRepository(connection)

        windows = repository.fetch_windows(args.lookback_hours)

        for window in windows:
            model = models.get(window.service)

            if model is None:
                skipped_count += 1
                continue

            prediction = model.predict(window.features)

            repository.save(window, prediction)

            analyzed_count += 1

            if prediction.is_anomaly:
                anomaly_count += 1

                logger.warning(
                    "Log anomaly detected",
                    extra={
                        "operation": "detect_anomaly",
                        "status": "detected",
                        "context": {
                            "service": window.service,
                            "window_start": window.window_start.isoformat(),
                            "log_count": window.features.log_count,
                            "error_rate": window.features.error_rate,
                            "decision_score": prediction.decision_score,
                            "model_version": prediction.model_version,
                        },
                    },
                )

    logger.info(
        "Anomaly detection completed",
        extra={
            "operation": "anomaly_detection",
            "status": "success",
            "context": {
                "analyzed_count": analyzed_count,
                "anomaly_count": anomaly_count,
                "skipped_count": skipped_count,
            },
        },
    )

    return 0


if __name__ == "__main__":
    raise SystemExit(main())

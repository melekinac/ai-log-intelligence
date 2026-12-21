import json
from pathlib import Path

from ai_log_intelligence.ml.anomaly_detector import (
    MODEL_VERSION,
    AnomalyDetector,
)
from ai_log_intelligence.ml.synthetic_dataset import (
    SERVICE_BASELINES,
    generate_windows,
)


def main() -> int:
    for index, service in enumerate(SERVICE_BASELINES):
        training_data = generate_windows(
            service,
            count=500,
            seed=100 + index,
        )

        normal_validation = generate_windows(
            service,
            count=200,
            seed=4000 + index,
        )

        anomaly_validation = generate_windows(
            service,
            count=100,
            seed=5000 + index,
            scenario="error_spike",
        ) + generate_windows(
            service,
            count=100,
            seed=6000 + index,
            scenario="traffic_spike",
        )

        normal_test = generate_windows(
            service,
            count=200,
            seed=7000 + index,
        )

        anomaly_test = generate_windows(
            service,
            count=100,
            seed=8000 + index,
            scenario="error_spike",
        ) + generate_windows(
            service,
            count=100,
            seed=9000 + index,
            scenario="traffic_spike",
        )

        detector = AnomalyDetector()

        detector.fit(training_data)

        threshold = detector.calibrate(
            normal_validation,
            anomaly_validation,
        )

        fp = sum(detector.predict(sample).is_anomaly for sample in normal_test)

        tp = sum(detector.predict(sample).is_anomaly for sample in anomaly_test)

        tn = len(normal_test) - fp
        fn = len(anomaly_test) - tp

        precision = tp / (tp + fp) if tp + fp else 0.0
        recall = tp / len(anomaly_test)

        f1 = 2 * precision * recall / (precision + recall) if precision + recall else 0.0

        model_path = Path(f"artifacts/models/{service}-{MODEL_VERSION}.joblib")

        detector.save(model_path)

        print(
            json.dumps(
                {
                    "service": service,
                    "model_version": MODEL_VERSION,
                    "threshold": round(threshold, 6),
                    "training_samples": len(training_data),
                    "validation_samples": (len(normal_validation) + len(anomaly_validation)),
                    "test_samples": (len(normal_test) + len(anomaly_test)),
                    "true_positive": tp,
                    "true_negative": tn,
                    "false_positive": fp,
                    "false_negative": fn,
                    "precision": round(precision, 4),
                    "recall": round(recall, 4),
                    "f1_score": round(f1, 4),
                    "model_path": str(model_path),
                },
                indent=4,
            )
        )

    return 0


if __name__ == "__main__":
    raise SystemExit(main())

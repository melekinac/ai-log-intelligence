from pathlib import Path

import pytest

from ai_log_intelligence.ml.anomaly_detector import (
    MODEL_VERSION,
    AnomalyDetector,
)
from ai_log_intelligence.ml.features import WindowFeatures
from ai_log_intelligence.ml.synthetic_dataset import generate_windows


def test_window_feature_vector() -> None:
    features = WindowFeatures(
        log_count=50,
        error_count=38,
        warning_count=4,
        critical_count=10,
    )

    assert features.to_vector() == pytest.approx([50.0, 0.76, 0.08, 0.20])


def test_predict_requires_training() -> None:
    detector = AnomalyDetector()

    sample = generate_windows("payment-service", 1, 42)[0]

    with pytest.raises(RuntimeError):
        detector.predict(sample)


def test_calibration_respects_false_positive_limit() -> None:
    detector = AnomalyDetector()

    detector.fit(generate_windows("payment-service", 100, 42))

    normal = generate_windows("payment-service", 50, 100)

    anomalies = generate_windows("payment-service", 50, 200, "error_spike")

    detector.calibrate(
        normal,
        anomalies,
        max_false_positive_rate=0.15,
    )

    false_positives = sum(detector.predict(sample).is_anomaly for sample in normal)

    assert false_positives / len(normal) <= 0.15


def test_model_artifact_roundtrip(tmp_path: Path) -> None:
    detector = AnomalyDetector()

    detector.fit(generate_windows("payment-service", 100, 42))

    sample = generate_windows("payment-service", 1, 100)[0]

    expected = detector.predict(sample)

    path = tmp_path / "model.joblib"

    detector.save(path)

    restored = AnomalyDetector.load(path)
    actual = restored.predict(sample)

    assert actual.is_anomaly == expected.is_anomaly
    assert actual.decision_score == pytest.approx(expected.decision_score)
    assert actual.model_version == MODEL_VERSION

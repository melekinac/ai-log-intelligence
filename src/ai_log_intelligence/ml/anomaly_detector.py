from collections.abc import Sequence
from dataclasses import dataclass
from math import isfinite
from pathlib import Path
from typing import Self

import joblib
from sklearn.ensemble import IsolationForest
from sklearn.utils.validation import check_is_fitted

from ai_log_intelligence.ml.features import WindowFeatures

MODEL_VERSION = "iforest-v2"


@dataclass(frozen=True, slots=True)
class AnomalyPrediction:
    is_anomaly: bool
    decision_score: float
    model_version: str = MODEL_VERSION


class AnomalyDetector:
    """Isolation Forest with calibrated decision threshold."""

    def __init__(self, random_state: int = 42) -> None:
        self._model = IsolationForest(
            n_estimators=200,
            contamination=0.05,
            random_state=random_state,
            n_jobs=1,
        )

        self._fitted = False
        self._threshold = 0.0

    def fit(self, samples: Sequence[WindowFeatures]) -> None:
        if len(samples) < 64:
            raise ValueError("Insufficient training samples.")

        self._fitted = False
        self._threshold = 0.0

        self._model.fit([sample.to_vector() for sample in samples])

        self._fitted = True

    def _scores(
        self,
        samples: Sequence[WindowFeatures],
    ) -> list[float]:
        if not self._fitted:
            raise RuntimeError("Model has not been trained.")

        if not samples:
            raise ValueError("Samples must not be empty.")

        scores = self._model.decision_function([sample.to_vector() for sample in samples])

        return [float(score) for score in scores]

    def calibrate(
        self,
        normal_samples: Sequence[WindowFeatures],
        anomaly_samples: Sequence[WindowFeatures],
        max_false_positive_rate: float = 0.15,
    ) -> float:
        """Select a threshold using labeled validation data."""

        if not 0 <= max_false_positive_rate <= 1:
            raise ValueError("Invalid false positive rate.")

        normal_scores = self._scores(normal_samples)
        anomaly_scores = self._scores(anomaly_samples)

        candidates = sorted({0.0, *normal_scores, *anomaly_scores})

        best_threshold = 0.0
        best_f1 = -1.0

        for threshold in candidates:
            fp = sum(score < threshold for score in normal_scores)

            false_positive_rate = fp / len(normal_scores)

            if false_positive_rate > max_false_positive_rate:
                continue

            tp = sum(score < threshold for score in anomaly_scores)

            fn = len(anomaly_scores) - tp

            denominator = 2 * tp + fp + fn

            f1 = 2 * tp / denominator if denominator > 0 else 0.0

            if f1 > best_f1:
                best_f1 = f1
                best_threshold = threshold

        self._threshold = best_threshold

        return self._threshold

    def predict(
        self,
        sample: WindowFeatures,
    ) -> AnomalyPrediction:
        raw_score = self._scores([sample])[0]

        calibrated_score = raw_score - self._threshold

        return AnomalyPrediction(
            is_anomaly=calibrated_score < 0,
            decision_score=calibrated_score,
        )

    def save(self, path: Path) -> None:
        if not self._fitted:
            raise RuntimeError("Cannot save an untrained model.")

        path.parent.mkdir(parents=True, exist_ok=True)

        joblib.dump(
            {
                "model": self._model,
                "threshold": self._threshold,
                "model_version": MODEL_VERSION,
            },
            path,
        )

    @classmethod
    def load(cls, path: Path) -> Self:
        """Load a locally trained, trusted model artifact."""

        artifact = joblib.load(path)

        if not isinstance(artifact, dict):
            raise ValueError("Invalid model artifact.")

        if artifact.get("model_version") != MODEL_VERSION:
            raise ValueError("Incompatible model version.")

        model = artifact.get("model")
        threshold = artifact.get("threshold")

        if not isinstance(model, IsolationForest):
            raise ValueError("Invalid model type.")

        if not isinstance(threshold, (int, float)):
            raise ValueError("Invalid model threshold.")

        if not isfinite(threshold):
            raise ValueError("Non-finite model threshold.")

        check_is_fitted(model)

        if model.n_features_in_ != 4:
            raise ValueError("Incompatible feature schema.")

        detector = cls()

        detector._model = model
        detector._threshold = float(threshold)
        detector._fitted = True

        return detector

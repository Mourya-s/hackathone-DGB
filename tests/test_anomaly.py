"""Unit tests for schema_guard.anomaly — pure, no Spark needed."""

from schema_guard.anomaly import AnomalyFeatures, priority, risk_score, zscore_anomaly_score
from schema_guard.detector import ColumnChange


def _change(change_type, confidence=1.0):
    return ColumnChange(
        column_name="x", change_type=change_type, old_value=None, new_value=None,
        confidence=confidence, evidence="test",
    )


def test_zscore_returns_neutral_with_insufficient_history():
    features = AnomalyFeatures(1, 0.5, 0.0, 5)
    assert zscore_anomaly_score(features, []) == 0.5
    assert zscore_anomaly_score(features, [features]) == 0.5


def test_zscore_zero_when_identical_to_history():
    history = [AnomalyFeatures(0, 0.0, 0.0, 3), AnomalyFeatures(0, 0.0, 0.0, 3)]
    features = AnomalyFeatures(0, 0.0, 0.0, 3)
    assert zscore_anomaly_score(features, history) == 0.0


def test_zscore_high_for_outlier():
    history = [AnomalyFeatures(0, 0.0, 0.0, 3) for _ in range(10)]
    outlier = AnomalyFeatures(10, 1.0, 1.0, 50)
    score = zscore_anomaly_score(outlier, history)
    assert score > 0.5


def test_risk_score_formula():
    # 0.6*0.8 + 0.3*0.65 + 0.1*1.0 = 0.48+0.195+0.1 = 0.775 -> 0.78 (rounded)
    score = risk_score(anomaly_score=0.8, impact_score=0.65, sla_breached=True)
    assert score == 0.78


def test_priority_thresholds():
    assert priority(0.71) == "P1"
    assert priority(0.7) == "P2"
    assert priority(0.4) == "P2"
    assert priority(0.39) == "P3"

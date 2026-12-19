"""Anomaly detection + risk prioritization (plan Section 5). Statistical
z-score baseline only — Isolation Forest is explicitly stretch-tier and out
of scope here (too little history in a hackathon run to justify it, and the
plan itself says so).
"""

from __future__ import annotations

import statistics
from dataclasses import dataclass


@dataclass
class AnomalyFeatures:
    columns_count_delta: int
    type_change_rate: float  # fraction of changes that are TYPE_CHANGE
    rename_likelihood: float  # avg confidence of PROBABLE_RENAME changes, 0 if none
    schema_volatility_30d: int  # number of schema_history rows in the last 30 days


def compute_features(changes: list, history_volatility_30d: int) -> AnomalyFeatures:
    """changes: list of ColumnChange (from detector.py)."""
    if not changes:
        return AnomalyFeatures(0, 0.0, 0.0, history_volatility_30d)

    added = sum(1 for c in changes if c.change_type == "ADDED")
    dropped = sum(1 for c in changes if c.change_type == "DROPPED")
    type_changes = sum(1 for c in changes if c.change_type == "TYPE_CHANGE")
    renames = [c for c in changes if c.change_type == "PROBABLE_RENAME"]

    return AnomalyFeatures(
        columns_count_delta=added - dropped,
        type_change_rate=type_changes / len(changes),
        rename_likelihood=(sum(c.confidence for c in renames) / len(renames)) if renames else 0.0,
        schema_volatility_30d=history_volatility_30d,
    )


def zscore_anomaly_score(features: AnomalyFeatures, history: list[AnomalyFeatures]) -> float:
    """z-score baseline (plan Section 5.1): anomaly_score = min(1.0, mean(|z|) / 3).
    With fewer than 2 history points, stddev is undefined -> return a neutral 0.5
    (we have no baseline yet, not "definitely safe" and not "definitely anomalous")."""
    if len(history) < 2:
        return 0.5

    dims = [
        ("columns_count_delta", lambda f: f.columns_count_delta),
        ("type_change_rate", lambda f: f.type_change_rate),
        ("rename_likelihood", lambda f: f.rename_likelihood),
        ("schema_volatility_30d", lambda f: f.schema_volatility_30d),
    ]

    z_values = []
    for _, getter in dims:
        history_values = [getter(h) for h in history]
        mean = statistics.mean(history_values)
        stdev = statistics.pstdev(history_values)
        current = getter(features)
        if stdev == 0:
            # Zero historical variance: any deviation from that constant is a
            # strong signal, not "no signal" (deviation from a perfectly
            # stable baseline is itself informative). Treat it as the z-score
            # cap (3) if different, or 0 if the current value also matches.
            z_values.append(0.0 if current == mean else 3.0)
            continue
        z_values.append(abs(current - mean) / stdev)

    mean_abs_z = sum(z_values) / len(z_values)
    return round(min(1.0, mean_abs_z / 3), 2)


def risk_score(anomaly_score: float, impact_score: float, sla_breached: bool) -> float:
    """Operational Risk Score (plan Section 5.2):
    0.6*anomaly_score + 0.3*impact_score + 0.1*sla_breach_flag"""
    sla = 1.0 if sla_breached else 0.0
    return round(0.6 * anomaly_score + 0.3 * impact_score + 0.1 * sla, 2)


def priority(score: float) -> str:
    """P1 > 0.7, P2 0.4-0.7, P3 < 0.4 (plan Section 5.2)."""
    if score > 0.7:
        return "P1"
    if score >= 0.4:
        return "P2"
    return "P3"

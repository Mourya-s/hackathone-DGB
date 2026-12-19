"""SchemaGuard orchestrator (plan Section 9, WP5): ties every existing module
together end to end for one tracked table. One run = one call to guard.run().

job_id is tracked throughout: it is attached to the IncidentCard, logged in
audit_log, and used (when the primary lineage source is job-scoped) to find
the table's actual downstream dependents without any manually maintained
list. When lineage truly is unavailable, the resulting incident narrative
says so explicitly (lineage_mode='NO_LINEAGE_AVAILABLE') rather than
silently treating the table as having no dependents.
"""

from __future__ import annotations

import json
import uuid
from dataclasses import asdict
from datetime import datetime, timezone

from schema_guard.anomaly import AnomalyFeatures, compute_features, priority, risk_score, zscore_anomaly_score
from schema_guard.impact import blast_radius_with_severity, change_type_weight, impact_score
from schema_guard.lineage import discover_edges, discover_lineage_for_job, load_edges_from_dependency_map, persist_edges
from schema_guard.narrator import IncidentCard, ModelConfig, narrate
from schema_guard.scan import scan_table

CATALOG = "mourya_s"
GUARD_SCHEMA = "schema_guard"
BANKING_SCHEMA = "banking"


def _now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def _history_features(spark, table_name: str, run_id: str) -> list[AnomalyFeatures]:
    """Pull the last 30 days of schema_history rows for this table, EXCLUDING
    the row scan_table() just wrote for this run_id, and turn each prior row
    into an AnomalyFeatures point for the z-score baseline. Without this
    exclusion the current change would be compared against a baseline that
    already includes itself, which skews the mean toward it and understates
    the anomaly score for exactly the event being scored."""
    rows = spark.sql(
        f"""
        SELECT change_detail
        FROM {CATALOG}.{GUARD_SCHEMA}.schema_history
        WHERE table_name = '{table_name}'
          AND run_id != '{run_id}'
          AND detected_ts >= current_timestamp() - INTERVAL 30 DAYS
        ORDER BY schema_version
        """
    ).collect()

    volatility = len(rows)
    features = []
    for row in rows:
        try:
            detail = json.loads(row["change_detail"])
        except (TypeError, json.JSONDecodeError):
            detail = []
        added = sum(1 for c in detail if c.get("change_type") == "ADDED")
        dropped = sum(1 for c in detail if c.get("change_type") == "DROPPED")
        type_changes = sum(1 for c in detail if c.get("change_type") == "TYPE_CHANGE")
        renames = [c for c in detail if c.get("change_type") == "PROBABLE_RENAME"]
        features.append(
            AnomalyFeatures(
                columns_count_delta=added - dropped,
                type_change_rate=(type_changes / len(detail)) if detail else 0.0,
                rename_likelihood=(sum(c.get("confidence", 0) for c in renames) / len(renames)) if renames else 0.0,
                schema_volatility_30d=volatility,
            )
        )
    return features


def _persist_impact_report(spark, card: IncidentCard, narrative: str, recommended_actions: list[str]) -> None:
    detail_json = json.dumps(card.change_detail).replace("'", "''")
    blast_json = json.dumps(card.blast_radius).replace("'", "''")
    narrative_escaped = narrative.replace("'", "''")
    actions_json = json.dumps(recommended_actions).replace("'", "''")

    spark.sql(
        f"""
        MERGE INTO {CATALOG}.{GUARD_SCHEMA}.impact_reports AS target
        USING (SELECT '{card.incident_id}' AS incident_id) AS source
        ON target.incident_id = source.incident_id
        WHEN NOT MATCHED THEN INSERT (
            incident_id, changed_table, change_detail, blast_radius,
            impact_score, risk_score, priority, narrative,
            recommended_actions, created_ts, status
        ) VALUES (
            '{card.incident_id}', '{card.changed_table}', '{detail_json}', '{blast_json}',
            {card.impact_score}, {card.risk_score}, '{card.priority}', '{narrative_escaped}',
            '{actions_json}', current_timestamp(), 'OPEN'
        )
        """
    )


def _audit(spark, run_id: str, action: str, obj: str, outcome: str, detail: str) -> None:
    detail_escaped = detail.replace("'", "''")
    spark.sql(
        f"""
        INSERT INTO {CATALOG}.{GUARD_SCHEMA}.audit_log
        VALUES ('{run_id}', current_timestamp(), 'framework', '{action}', '{obj}', '{outcome}', '{detail_escaped}')
        """
    )


def run(
    spark,
    table_name: str,
    job_id: int | None = None,
    static_config_path: str | None = None,
    layer: str = "silver",
    sla_breached: bool = False,
    model_config: ModelConfig | None = None,
) -> dict | None:
    """One end-to-end Schema Guard pass for `table_name`:
      scan -> (if changed) lineage -> impact -> anomaly/risk -> narrate -> persist.

    Returns None if the scan found NO_CHANGE (nothing to report). Otherwise
    returns the persisted incident summary dict.

    Lineage resolution order:
      1. If job_id is given, try discover_lineage_for_job(job_id) first — the
         plug-and-play path, no manual table list needed.
      2. If that is unavailable (mode='NO_LINEAGE_AVAILABLE') and
         static_config_path is given, fall back to discover_edges() against
         our own pre-mapped tables.yaml.
      3. If neither yields edges, the incident is still reported, with
         lineage_mode='NO_LINEAGE_AVAILABLE' stated explicitly in the
         narrative — never silently treated as "no downstream impact."
    """
    run_id = str(uuid.uuid4())
    scan_result = scan_table(spark, table_name, run_id)

    if scan_result["change_type"] in ("NO_CHANGE", "INITIAL"):
        # NO_CHANGE: nothing changed, nothing to report.
        # INITIAL: first time this table has ever been scanned — this is
        # onboarding, not an incident. There is no prior schema to diff
        # against, so change_detail would be empty; creating an incident
        # report here would be a report about nothing.
        _audit(spark, run_id, "SCAN", table_name, "SUCCESS", scan_result["change_type"])
        return None

    # --- Lineage resolution ---
    lineage_mode = "NO_LINEAGE_AVAILABLE"
    edges = []

    if job_id is not None:
        job_result = discover_lineage_for_job(spark, job_id)
        if job_result.mode == "SYSTEM_LINEAGE":
            edges = job_result.edges
            lineage_mode = "SYSTEM_LINEAGE"

    if not edges and static_config_path:
        table_prefix = table_name.rsplit(".", 1)[0] + "."
        fallback_edges, fallback_mode = discover_edges(spark, table_prefix, static_config_path)
        if fallback_edges:
            edges = fallback_edges
            lineage_mode = fallback_mode

    if edges:
        persist_edges(spark, edges)
        _audit(
            spark, run_id, "LINEAGE_DISCOVERY", table_name, "SUCCESS",
            f"job_id={job_id}, mode={lineage_mode}, edge_count={len(edges)}",
        )
    else:
        _audit(
            spark, run_id, "LINEAGE_DISCOVERY", table_name, "NO_LINEAGE_AVAILABLE",
            f"job_id={job_id}, no system lineage and no fallback edges found",
        )

    persisted_edges = load_edges_from_dependency_map(spark) if edges else []
    blast = blast_radius_with_severity(table_name, persisted_edges) if persisted_edges else {}

    # --- Impact + anomaly + risk ---
    change_types = [c.change_type for c in scan_result["changes"]]
    impact = impact_score(change_types, blast, layer, sla_breached)

    history = _history_features(spark, table_name, run_id)
    current_features = compute_features(scan_result["changes"], len(history))
    anomaly = zscore_anomaly_score(current_features, history)
    risk = risk_score(anomaly, impact, sla_breached)
    prio = priority(risk)

    spark.sql(
        f"""
        INSERT INTO {CATALOG}.{GUARD_SCHEMA}.anomaly_scores
        VALUES ('{table_name}', '{run_id}', '{json.dumps(asdict(current_features))}', {anomaly}, 'ZSCORE', current_timestamp())
        """
    )

    # --- Narrate ---
    incident_id = f"SG-{datetime.now(timezone.utc).strftime('%Y%m%d')}-{run_id[:8]}"
    change_detail_dicts = [
        {
            "column_name": c.column_name,
            "change_type": c.change_type,
            "old_value": c.old_value,
            "new_value": c.new_value,
            "confidence": c.confidence,
            "evidence": c.evidence,
        }
        for c in scan_result["changes"]
    ]

    card = IncidentCard(
        incident_id=incident_id,
        changed_table=table_name,
        job_id=job_id,
        change_type=scan_result["change_type"],
        change_detail=change_detail_dicts,
        blast_radius=blast,
        impact_score=impact,
        risk_score=risk,
        priority=prio,
        lineage_mode=lineage_mode,
    )

    narration = narrate(card, model_config=model_config, spark=spark)

    recommended_actions = [
        "Review the detected change and confirm whether it was intentional.",
        "If unintentional, roll back the source schema or update downstream consumers.",
        "Re-run Schema Guard after remediation to confirm the incident clears.",
    ]
    if lineage_mode == "NO_LINEAGE_AVAILABLE":
        recommended_actions.insert(
            0, "Configure lineage for this table (grant system.access, or add a static mapping) before relying on blast-radius scoring."
        )

    _persist_impact_report(spark, card, narration["narrative"], recommended_actions)
    _audit(
        spark, run_id, "INCIDENT_CREATED", incident_id, "SUCCESS",
        f"priority={prio}, risk_score={risk}, narration_source={narration['source']}",
    )

    return {
        "incident_id": incident_id,
        "changed_table": table_name,
        "job_id": job_id,
        "lineage_mode": lineage_mode,
        "impact_score": impact,
        "anomaly_score": anomaly,
        "risk_score": risk,
        "priority": prio,
        "narrative": narration["narrative"],
        "narration_source": narration["source"],
    }

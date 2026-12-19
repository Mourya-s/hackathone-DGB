"""Primary lineage source: Unity Catalog system.access.table_lineage (plan
Section 4.3.1). Zero parsing, already maintained by Databricks whenever a
job/notebook reads/writes a tracked table.

Known caveat for this workspace (observed 2026-12-19): the hackathon account
does not have USE SCHEMA on system.access, so this source returns an empty
list rather than raising — the caller (lineage.py) treats that as "try the
next source," per plan Section 4.3.3's fallback ordering, never as a crash.

Column-name caveat: discover_job_tables/discover_edges_for_job filter on
entity_type='JOB' and entity_id=<job_id>, per Databricks' documented
table_lineage schema. This could not be verified against a live row in this
workspace (no USE SCHEMA access to even DESCRIBE the table) — if a target
workspace's schema differs, the try/except here still fails safe (empty
result, not a crash), but the job-scoped query may need its column names
adjusted for that workspace's actual system-table version.
"""

from __future__ import annotations

from dataclasses import dataclass


@dataclass
class Edge:
    source: str
    target: str
    via_job_id: int | None
    via_task: str | None
    detection_mode: str  # SYSTEM_LINEAGE | JOBS_API | STATIC_CONFIG
    confidence: float


def discover_edges_system_lineage(spark, table_filter_prefix: str, lookback_days: int = 7) -> list[Edge]:
    """SELECT from system.access.table_lineage for tables under table_filter_prefix
    (e.g. 'mourya_s.banking.'). Returns [] (not an exception) if the account lacks
    USE SCHEMA on system.access, or if no lineage has been recorded yet."""
    try:
        rows = spark.sql(
            f"""
            SELECT DISTINCT source_table_full_name, target_table_full_name
            FROM system.access.table_lineage
            WHERE (source_table_full_name LIKE '{table_filter_prefix}%'
                   OR target_table_full_name LIKE '{table_filter_prefix}%')
              AND event_date >= current_date() - INTERVAL {lookback_days} DAYS
              AND source_table_full_name IS NOT NULL
              AND target_table_full_name IS NOT NULL
            """
        ).collect()
    except Exception:
        # Insufficient permissions, feature not enabled, or any other access
        # issue: treat as "no system lineage available," not a fatal error.
        return []

    return [
        Edge(
            source=row["source_table_full_name"],
            target=row["target_table_full_name"],
            via_job_id=None,
            via_task=None,
            detection_mode="SYSTEM_LINEAGE",
            confidence=1.0,
        )
        for row in rows
    ]


def discover_job_tables(spark, job_id: int, lookback_days: int = 30) -> dict[str, list[str]]:
    """Find every table a given Databricks Job's runs have read/written, using
    system.access.table_lineage's entity_type/entity_id columns (set to 'JOB'
    and the job's id for lineage events produced by that job's runs) — the
    plug-and-play entry point: give it a job_id, get its tables back with zero
    manually-maintained table lists.

    Returns {"source_tables": [...], "target_tables": [...]} (deduplicated,
    sorted). Returns empty lists (not an exception) on any access issue."""
    try:
        rows = spark.sql(
            f"""
            SELECT DISTINCT source_table_full_name, target_table_full_name
            FROM system.access.table_lineage
            WHERE entity_type = 'JOB'
              AND entity_id = '{job_id}'
              AND event_date >= current_date() - INTERVAL {lookback_days} DAYS
            """
        ).collect()
    except Exception:
        return {"source_tables": [], "target_tables": []}

    sources = sorted({r["source_table_full_name"] for r in rows if r["source_table_full_name"]})
    targets = sorted({r["target_table_full_name"] for r in rows if r["target_table_full_name"]})
    return {"source_tables": sources, "target_tables": targets}


def discover_edges_for_job(spark, job_id: int, lookback_days: int = 30) -> list[Edge]:
    """All lineage edges (source->target) produced by a given job's runs,
    tagged with via_job_id so the caller can tell which job produced each edge."""
    try:
        rows = spark.sql(
            f"""
            SELECT DISTINCT source_table_full_name, target_table_full_name
            FROM system.access.table_lineage
            WHERE entity_type = 'JOB'
              AND entity_id = '{job_id}'
              AND event_date >= current_date() - INTERVAL {lookback_days} DAYS
              AND source_table_full_name IS NOT NULL
              AND target_table_full_name IS NOT NULL
            """
        ).collect()
    except Exception:
        return []

    return [
        Edge(
            source=row["source_table_full_name"],
            target=row["target_table_full_name"],
            via_job_id=job_id,
            via_task=None,
            detection_mode="SYSTEM_LINEAGE",
            confidence=1.0,
        )
        for row in rows
    ]

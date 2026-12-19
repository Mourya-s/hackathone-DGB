"""Lineage discovery orchestrator (plan Section 4.3).

Two entry points, deliberately kept separate:

  discover_edges(...)      - for OUR OWN pre-mapped banking demo tables.
                              Tries system lineage first; only falls back to
                              config/tables.yaml (an explicit, hand-written
                              map for exactly these tables) if system lineage
                              returns nothing.

  discover_edges_for_job(...) in lineage_sources.system_lineage
                            - the plug-and-play entry point for an ARBITRARY
                              Databricks Job: give it a job_id, get back
                              every table that job's runs have touched, with
                              NO fallback to any config file, because no
                              config file exists for an arbitrary job the
                              user never pre-mapped. If system lineage is
                              unavailable, the caller gets an explicit
                              "no lineage available" result and must decide
                              what to do next — it is never silently filled
                              in from a static file that was never written
                              for that job.

Edges always carry detection_mode (SYSTEM_LINEAGE vs STATIC_CONFIG) so a
caller/dashboard can distinguish automatically-discovered dependencies from
fallback ones at a glance — never hidden.
"""

from __future__ import annotations

from dataclasses import dataclass

from schema_guard.lineage_sources.static_config import discover_edges_static_config
from schema_guard.lineage_sources.system_lineage import (
    Edge,
    discover_edges_for_job,
    discover_edges_system_lineage,
    discover_job_tables,
)

CATALOG = "mourya_s"
GUARD_SCHEMA = "schema_guard"


@dataclass
class JobLineageResult:
    job_id: int
    edges: list[Edge]
    mode: str  # SYSTEM_LINEAGE | NO_LINEAGE_AVAILABLE
    tables: dict[str, list[str]]


def discover_edges(spark, table_filter_prefix: str, static_config_path: str) -> tuple[list[Edge], str]:
    """For our own pre-mapped banking demo tables only. Returns (edges, mode_used):
    'SYSTEM_LINEAGE' or 'STATIC_CONFIG'."""
    system_edges = discover_edges_system_lineage(spark, table_filter_prefix)
    if system_edges:
        return system_edges, "SYSTEM_LINEAGE"

    static_edges = discover_edges_static_config(static_config_path)
    return static_edges, "STATIC_CONFIG"


def discover_lineage_for_job(spark, job_id: int, lookback_days: int = 30) -> JobLineageResult:
    """Plug-and-play entry point: no table list, no config file — give it a
    job_id and get back the tables and edges that job's own run history shows
    in system.access.table_lineage. If that is unavailable (no permission,
    nothing recorded yet, or the job has never actually run), this returns
    mode='NO_LINEAGE_AVAILABLE' and empty lists rather than guessing from a
    config file that was never written for this job.
    """
    edges = discover_edges_for_job(spark, job_id, lookback_days)
    tables = discover_job_tables(spark, job_id, lookback_days)

    if not edges and not tables["source_tables"] and not tables["target_tables"]:
        return JobLineageResult(job_id=job_id, edges=[], mode="NO_LINEAGE_AVAILABLE", tables=tables)

    return JobLineageResult(job_id=job_id, edges=edges, mode="SYSTEM_LINEAGE", tables=tables)


def persist_edges(spark, edges: list[Edge]) -> None:
    """Idempotent MERGE into dependency_map on (source_table, target_table, detection_mode)."""
    if not edges:
        return

    from pyspark.sql.types import DoubleType, LongType, StringType, StructField, StructType

    # Explicit schema: via_job_id/via_task are often all-None (e.g. STATIC_CONFIG
    # edges), which Spark's type inference cannot handle from Row objects alone.
    schema = StructType(
        [
            StructField("source_table", StringType(), True),
            StructField("target_table", StringType(), True),
            StructField("via_job_id", LongType(), True),
            StructField("via_task", StringType(), True),
            StructField("detection_mode", StringType(), True),
            StructField("confidence", DoubleType(), True),
        ]
    )

    data = [
        (e.source, e.target, e.via_job_id, e.via_task, e.detection_mode, float(e.confidence))
        for e in edges
    ]
    df = spark.createDataFrame(data, schema=schema)
    df.createOrReplaceTempView("_dependency_map_staging")
    spark.sql(
        f"""
        MERGE INTO {CATALOG}.{GUARD_SCHEMA}.dependency_map AS target
        USING (
            SELECT *, current_timestamp() AS now_ts FROM _dependency_map_staging
        ) AS source
        ON target.source_table = source.source_table
           AND target.target_table = source.target_table
           AND target.detection_mode = source.detection_mode
        WHEN MATCHED THEN UPDATE SET
            via_job_id = source.via_job_id,
            via_task = source.via_task,
            confidence = source.confidence,
            last_seen_ts = source.now_ts
        WHEN NOT MATCHED THEN INSERT (
            source_table, target_table, via_job_id, via_task,
            detection_mode, confidence, first_seen_ts, last_seen_ts
        ) VALUES (
            source.source_table, source.target_table, source.via_job_id, source.via_task,
            source.detection_mode, source.confidence, source.now_ts, source.now_ts
        )
        """
    )


def load_edges_from_dependency_map(spark) -> list[Edge]:
    """Read back the persisted dependency_map (used by impact.py for BFS)."""
    rows = spark.sql(
        f"SELECT source_table, target_table, via_job_id, via_task, detection_mode, confidence "
        f"FROM {CATALOG}.{GUARD_SCHEMA}.dependency_map"
    ).collect()
    return [
        Edge(
            source=r["source_table"],
            target=r["target_table"],
            via_job_id=r["via_job_id"],
            via_task=r["via_task"],
            detection_mode=r["detection_mode"],
            confidence=r["confidence"],
        )
        for r in rows
    ]

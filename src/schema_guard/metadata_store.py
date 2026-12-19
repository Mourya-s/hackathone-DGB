"""Metadata store: idempotent MERGE writes into schema_registry, schema_history,
and column_metadata (plan Section 3.1). Requires Spark — this module is the
thin persistence layer around the pure fingerprint.py / detector.py logic.
"""

from __future__ import annotations

import json
from datetime import datetime, timezone

from schema_guard.detector import ColumnChange, change_summary

CATALOG = "mourya_s"
GUARD_SCHEMA = "schema_guard"


def _now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def next_schema_version(spark, table_name: str) -> int:
    row = (
        spark.sql(
            f"""
            SELECT max(schema_version) AS v
            FROM {CATALOG}.{GUARD_SCHEMA}.schema_history
            WHERE table_name = '{table_name}'
            """
        )
        .collect()[0]
    )
    return (row["v"] or 0) + 1


def record_schema_registry(spark, table_name: str, schema_hash: str, status: str) -> None:
    """Idempotent MERGE on table_name."""
    spark.sql(
        f"""
        MERGE INTO {CATALOG}.{GUARD_SCHEMA}.schema_registry AS target
        USING (SELECT '{table_name}' AS table_name, '{schema_hash}' AS schema_hash,
                      current_timestamp() AS last_checked_ts, '{status}' AS status) AS source
        ON target.table_name = source.table_name
        WHEN MATCHED THEN UPDATE SET
            schema_hash = source.schema_hash,
            last_checked_ts = source.last_checked_ts,
            status = source.status,
            schema_version = CASE WHEN target.schema_hash != source.schema_hash
                                   THEN coalesce(target.schema_version, 0) + 1
                                   ELSE target.schema_version END
        WHEN NOT MATCHED THEN INSERT (table_name, schema_version, schema_hash, last_checked_ts, status)
            VALUES (source.table_name, 1, source.schema_hash, source.last_checked_ts, source.status)
        """
    )


def record_schema_history(
    spark,
    table_name: str,
    schema_version: int,
    schema_hash: str,
    schema_json: str,
    change_type: str,
    changes: list[ColumnChange],
    run_id: str,
) -> None:
    """Idempotent MERGE on (table_name, schema_version)."""
    change_detail = json.dumps(
        [
            {
                "column_name": c.column_name,
                "change_type": c.change_type,
                "old_value": c.old_value,
                "new_value": c.new_value,
                "confidence": c.confidence,
                "evidence": c.evidence,
            }
            for c in changes
        ]
    )
    schema_json_escaped = schema_json.replace("'", "''")
    change_detail_escaped = change_detail.replace("'", "''")

    spark.sql(
        f"""
        MERGE INTO {CATALOG}.{GUARD_SCHEMA}.schema_history AS target
        USING (SELECT '{table_name}' AS table_name, {schema_version} AS schema_version,
                      '{schema_hash}' AS schema_hash, '{schema_json_escaped}' AS schema_json,
                      '{change_type}' AS change_type, '{change_detail_escaped}' AS change_detail,
                      current_timestamp() AS detected_ts, '{run_id}' AS run_id) AS source
        ON target.table_name = source.table_name AND target.schema_version = source.schema_version
        WHEN MATCHED THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *
        """
    )


def record_column_metadata(spark, table_name: str, schema_version: int, schema_dict: dict) -> None:
    """Idempotent MERGE on (table_name, schema_version, column_name)."""
    fields = schema_dict.get("fields", [])
    if not fields:
        return

    from pyspark.sql import Row

    rows = [
        Row(
            table_name=table_name,
            schema_version=schema_version,
            column_name=f["name"],
            data_type=str(f["type"]),
            ordinal=i,
            nullable=f["nullable"],
        )
        for i, f in enumerate(fields)
    ]
    df = spark.createDataFrame(rows)
    df.createOrReplaceTempView("_column_metadata_staging")
    spark.sql(
        f"""
        MERGE INTO {CATALOG}.{GUARD_SCHEMA}.column_metadata AS target
        USING _column_metadata_staging AS source
        ON target.table_name = source.table_name
           AND target.schema_version = source.schema_version
           AND target.column_name = source.column_name
        WHEN MATCHED THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *
        """
    )


def get_last_schema(spark, table_name: str) -> dict | None:
    """Most recent schema_json for a table, parsed back to dict, or None if never recorded."""
    row = (
        spark.sql(
            f"""
            SELECT schema_json
            FROM {CATALOG}.{GUARD_SCHEMA}.schema_history
            WHERE table_name = '{table_name}'
            ORDER BY schema_version DESC
            LIMIT 1
            """
        )
        .collect()
    )
    if not row:
        return None
    return json.loads(row[0]["schema_json"])

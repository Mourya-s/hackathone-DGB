"""Schema scan orchestration: fingerprint -> fast-path hash check -> diff ->
persist to schema_registry/schema_history/column_metadata.

This is the WP3 slice of guard.run() (plan Section 9, WP5 adds lineage/impact/
narrator on top). Called once per tracked table per run.
"""

from __future__ import annotations

import json

from schema_guard.detector import change_summary, diff_schemas
from schema_guard.fingerprint import compute_schema_hash
from schema_guard.metadata_store import (
    get_last_schema,
    next_schema_version,
    record_column_metadata,
    record_schema_history,
    record_schema_registry,
)


def scan_table(spark, table_name: str, run_id: str) -> dict:
    """Fingerprint a table's current schema, diff against its last recorded
    schema, and persist the result. Returns a summary dict including the
    detected ColumnChange list for the caller (e.g. impact analysis in WP4)."""
    current_schema = spark.table(table_name).schema.jsonValue()
    current_hash = compute_schema_hash(current_schema)

    last_schema = get_last_schema(spark, table_name)

    if last_schema is None:
        # First time seeing this table: INITIAL, no diff possible.
        version = 1
        record_schema_registry(spark, table_name, current_hash, "NEW")
        record_schema_history(
            spark, table_name, version, current_hash,
            json.dumps(current_schema), "INITIAL", [], run_id,
        )
        record_column_metadata(spark, table_name, version, current_schema)
        return {
            "table": table_name,
            "status": "NEW",
            "change_type": "INITIAL",
            "changes": [],
            "schema_version": version,
        }

    last_hash = compute_schema_hash(last_schema)
    if last_hash == current_hash:
        # Fast path: hash equality -> NO_CHANGE, no new schema_history row needed.
        record_schema_registry(spark, table_name, current_hash, "OK")
        return {
            "table": table_name,
            "status": "OK",
            "change_type": "NO_CHANGE",
            "changes": [],
            "schema_version": None,
        }

    changes = diff_schemas(last_schema, current_schema)
    version = next_schema_version(spark, table_name)
    change_type = changes[0].change_type if len(changes) == 1 else "MULTIPLE"

    record_schema_registry(spark, table_name, current_hash, "CHANGED")
    record_schema_history(
        spark, table_name, version, current_hash,
        json.dumps(current_schema), change_type, changes, run_id,
    )
    record_column_metadata(spark, table_name, version, current_schema)

    return {
        "table": table_name,
        "status": "CHANGED",
        "change_type": change_type,
        "changes": changes,
        "schema_version": version,
        "summary": change_summary(changes),
    }


def scan_all(spark, table_names: list[str], run_id: str) -> list[dict]:
    return [scan_table(spark, t, run_id) for t in table_names]

"""Schema Guard — Data Lineage & Change Impact Detection.

Usage on Databricks:

    import schema_guard

    # 1. Point to your catalog (once per session)
    schema_guard.configure(catalog="my_catalog")

    # 2. Create metadata tables (first time only)
    schema_guard.setup(spark)

    # 3. Scan a table for schema changes
    result = schema_guard.scan(spark, "my_catalog.my_schema.my_table")

    # 4. Full guard pass (scan + lineage + impact + risk + narrative)
    incident = schema_guard.guard(spark, "my_catalog.my_schema.my_table")

    # 5. With AI narration (optional)
    from schema_guard.narrator import ModelConfig
    config = ModelConfig(provider="databricks_ai_query", model_name="system.ai.claude-sonnet-5-5")
    incident = schema_guard.guard(spark, "my_table", model_config=config)
"""

from schema_guard.config import configure
from schema_guard.guard import run as guard
from schema_guard.scan import scan_all, scan_table as scan


def setup(spark, catalog: str | None = None, guard_schema: str = "schema_guard") -> None:
    """Create the Schema Guard metadata tables in Unity Catalog.

    Call once per workspace. Safe to re-run (uses CREATE TABLE IF NOT EXISTS).
    """
    if catalog:
        configure(catalog, guard_schema)

    from schema_guard.config import get_catalog, get_guard_schema
    cat = get_catalog()
    gs = get_guard_schema()

    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {cat}.{gs}")

    ddl = [
        f"""CREATE TABLE IF NOT EXISTS {cat}.{gs}.schema_registry (
            table_name STRING, schema_version INT, schema_hash STRING,
            last_checked_ts TIMESTAMP, status STRING
        )""",
        f"""CREATE TABLE IF NOT EXISTS {cat}.{gs}.schema_history (
            table_name STRING, schema_version INT, schema_hash STRING,
            schema_json STRING, change_type STRING, change_detail STRING,
            detected_ts TIMESTAMP, run_id STRING
        )""",
        f"""CREATE TABLE IF NOT EXISTS {cat}.{gs}.column_metadata (
            table_name STRING, schema_version INT, column_name STRING,
            data_type STRING, ordinal INT, nullable BOOLEAN
        )""",
        f"""CREATE TABLE IF NOT EXISTS {cat}.{gs}.dependency_map (
            source_table STRING, target_table STRING, via_job_id LONG,
            via_task STRING, detection_mode STRING, confidence DOUBLE,
            first_seen_ts TIMESTAMP, last_seen_ts TIMESTAMP
        )""",
        f"""CREATE TABLE IF NOT EXISTS {cat}.{gs}.impact_reports (
            incident_id STRING, changed_table STRING, change_detail STRING,
            blast_radius STRING, impact_score DOUBLE, risk_score DOUBLE,
            priority STRING, narrative STRING, recommended_actions STRING,
            created_ts TIMESTAMP, status STRING
        )""",
        f"""CREATE TABLE IF NOT EXISTS {cat}.{gs}.anomaly_scores (
            table_name STRING, run_id STRING, features STRING,
            anomaly_score DOUBLE, method STRING, computed_ts TIMESTAMP
        )""",
        f"""CREATE TABLE IF NOT EXISTS {cat}.{gs}.dq_results (
            table_name STRING, check_name STRING, check_type STRING,
            passed BOOLEAN, details STRING, run_ts TIMESTAMP
        )""",
        f"""CREATE TABLE IF NOT EXISTS {cat}.{gs}.audit_log (
            run_id STRING, ts TIMESTAMP, actor STRING, action STRING,
            object STRING, outcome STRING, detail STRING
        )""",
        f"""CREATE TABLE IF NOT EXISTS {cat}.{gs}.quarantine (
            source_table STRING, record STRING, reason STRING,
            check_type STRING, quarantined_ts TIMESTAMP
        )""",
    ]
    for stmt in ddl:
        spark.sql(stmt)

    print(f"Schema Guard metadata tables ready in {cat}.{gs}")


__all__ = ["configure", "setup", "scan", "scan_all", "guard"]

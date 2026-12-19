# Databricks notebook source
# MAGIC %md
# MAGIC # 01 — Setup & Data Generation
# MAGIC Creates the `mourya_s.banking` and `mourya_s.schema_guard` schemas, all framework
# MAGIC metadata tables (exact DDL from plan Section 3.1), generates synthetic source data,
# MAGIC and loads it into Unity Catalog Volumes for Bronze ingestion to read.
# MAGIC
# MAGIC Run this notebook first. `02_pipeline_happy_path` depends on its output.

# COMMAND ----------

CATALOG = "mourya_s"
BANKING_SCHEMA = "banking"
GUARD_SCHEMA = "schema_guard"

spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.{BANKING_SCHEMA}")
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.{GUARD_SCHEMA}")
spark.sql(f"CREATE VOLUME IF NOT EXISTS {CATALOG}.{BANKING_SCHEMA}.source_files")

print(f"Schemas ready: {CATALOG}.{BANKING_SCHEMA}, {CATALOG}.{GUARD_SCHEMA}")
print(f"Volume ready: {CATALOG}.{BANKING_SCHEMA}.source_files")

# COMMAND ----------

# MAGIC %md ## Framework metadata tables — exact DDL (plan Section 3.1)

# COMMAND ----------

DDL_STATEMENTS = [
    f"""
    CREATE TABLE IF NOT EXISTS {CATALOG}.{GUARD_SCHEMA}.schema_registry (
      table_name        STRING,
      schema_version    INT,
      schema_hash       STRING,
      last_checked_ts   TIMESTAMP,
      status            STRING
    ) USING DELTA
    """,
    f"""
    CREATE TABLE IF NOT EXISTS {CATALOG}.{GUARD_SCHEMA}.schema_history (
      table_name        STRING,
      schema_version    INT,
      schema_hash       STRING,
      schema_json       STRING,
      change_type       STRING,
      change_detail     STRING,
      detected_ts       TIMESTAMP,
      run_id            STRING
    ) USING DELTA
    """,
    f"""
    CREATE TABLE IF NOT EXISTS {CATALOG}.{GUARD_SCHEMA}.column_metadata (
      table_name        STRING,
      schema_version    INT,
      column_name       STRING,
      data_type         STRING,
      ordinal           INT,
      nullable          BOOLEAN
    ) USING DELTA
    """,
    f"""
    CREATE TABLE IF NOT EXISTS {CATALOG}.{GUARD_SCHEMA}.dependency_map (
      source_table      STRING,
      target_table      STRING,
      via_job_id        BIGINT,
      via_task          STRING,
      detection_mode    STRING,
      confidence        DOUBLE,
      first_seen_ts     TIMESTAMP,
      last_seen_ts      TIMESTAMP
    ) USING DELTA
    """,
    f"""
    CREATE TABLE IF NOT EXISTS {CATALOG}.{GUARD_SCHEMA}.impact_reports (
      incident_id       STRING,
      changed_table     STRING,
      change_detail     STRING,
      blast_radius      STRING,
      impact_score      DOUBLE,
      risk_score        DOUBLE,
      priority          STRING,
      narrative         STRING,
      recommended_actions STRING,
      created_ts        TIMESTAMP,
      status            STRING
    ) USING DELTA
    """,
    f"""
    CREATE TABLE IF NOT EXISTS {CATALOG}.{GUARD_SCHEMA}.anomaly_scores (
      table_name        STRING,
      run_id            STRING,
      feature_json      STRING,
      anomaly_score     DOUBLE,
      method            STRING,
      scored_ts         TIMESTAMP
    ) USING DELTA
    """,
    f"""
    CREATE TABLE IF NOT EXISTS {CATALOG}.{GUARD_SCHEMA}.dq_results (
      run_id            STRING,
      table_name        STRING,
      check_name        STRING,
      passed            BOOLEAN,
      metric_value      DOUBLE,
      threshold         DOUBLE,
      failed_rows       BIGINT,
      checked_ts        TIMESTAMP
    ) USING DELTA
    """,
    f"""
    CREATE TABLE IF NOT EXISTS {CATALOG}.{GUARD_SCHEMA}.audit_log (
      run_id            STRING,
      ts                TIMESTAMP,
      actor             STRING,
      action            STRING,
      object            STRING,
      outcome           STRING,
      detail            STRING
    ) USING DELTA
    """,
    f"""
    CREATE TABLE IF NOT EXISTS {CATALOG}.{BANKING_SCHEMA}.quarantine (
      source_table      STRING,
      batch_id          STRING,
      record            STRING,
      rejection_reason  STRING,
      check_name        STRING,
      quarantined_ts    TIMESTAMP
    ) USING DELTA
    """,
]

for ddl in DDL_STATEMENTS:
    spark.sql(ddl)

print(f"Created {len(DDL_STATEMENTS)} framework/metadata tables.")

# COMMAND ----------

# MAGIC %md ## Verify all 9 metadata tables exist

# COMMAND ----------

expected_tables = {
    f"{CATALOG}.{GUARD_SCHEMA}.schema_registry",
    f"{CATALOG}.{GUARD_SCHEMA}.schema_history",
    f"{CATALOG}.{GUARD_SCHEMA}.column_metadata",
    f"{CATALOG}.{GUARD_SCHEMA}.dependency_map",
    f"{CATALOG}.{GUARD_SCHEMA}.impact_reports",
    f"{CATALOG}.{GUARD_SCHEMA}.anomaly_scores",
    f"{CATALOG}.{GUARD_SCHEMA}.dq_results",
    f"{CATALOG}.{GUARD_SCHEMA}.audit_log",
    f"{CATALOG}.{BANKING_SCHEMA}.quarantine",
}

existing = set()
for row in spark.sql(f"SHOW TABLES IN {CATALOG}.{GUARD_SCHEMA}").collect():
    existing.add(f"{CATALOG}.{GUARD_SCHEMA}.{row['tableName']}")
for row in spark.sql(f"SHOW TABLES IN {CATALOG}.{BANKING_SCHEMA}").collect():
    existing.add(f"{CATALOG}.{BANKING_SCHEMA}.{row['tableName']}")

missing = expected_tables - existing
assert not missing, f"Missing metadata tables: {missing}"
print("All 9 metadata tables verified present.")

# COMMAND ----------

# MAGIC %md ## Generate synthetic source data and upload to the Volume
# MAGIC
# MAGIC `data/generate_data.py` is synced into this Databricks Workspace folder alongside this
# MAGIC notebook, at `<project_root>/data/generate_data.py` relative to this notebook's own
# MAGIC `<project_root>/notebooks/` location. The notebook's own workspace path (available via
# MAGIC `dbutils.notebook.entry_point`) is used to derive this reliably, since the driver's
# MAGIC `os.getcwd()` does not reflect the workspace file tree.

# COMMAND ----------

import os
import sys

notebook_path = (
    dbutils.notebook.entry_point.getDbutils().notebook().getContext().notebookPath().get()
)
# notebook_path looks like /Users/.../schema_guard/notebooks/01_setup_and_data_gen
project_root_ws_path = "/Workspace" + os.path.dirname(os.path.dirname(notebook_path))

sys.path.insert(0, os.path.join(project_root_ws_path, "data"))
from generate_data import main as generate_main  # noqa: E402

# Generate directly onto the Volume's own filesystem path (a UC Volume is mounted as a
# normal path for the driver's local filesystem) — avoids dbutils.fs.cp's file: scheme,
# which this account's permissions do not allow.
volume_path = f"/Volumes/{CATALOG}/{BANKING_SCHEMA}/source_files"
sys.argv = ["generate_data.py", "--out-dir", volume_path]
generate_main()

print(f"Source files written to {volume_path}")
display(dbutils.fs.ls(volume_path))

# COMMAND ----------

# MAGIC %md ## Record setup completion in audit_log

# COMMAND ----------

import uuid
from datetime import datetime

run_id = str(uuid.uuid4())
spark.sql(f"""
    INSERT INTO {CATALOG}.{GUARD_SCHEMA}.audit_log
    VALUES ('{run_id}', current_timestamp(), 'framework', 'SETUP_COMPLETE',
            '{CATALOG}.{BANKING_SCHEMA}', 'SUCCESS',
            'Schemas, metadata tables, and synthetic data created.')
""")

print(f"Setup complete. run_id={run_id}")

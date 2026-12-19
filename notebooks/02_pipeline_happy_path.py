# Databricks notebook source
# MAGIC %md
# MAGIC # 02 — Medallion Happy Path
# MAGIC Bronze -> Silver -> Gold, with DQ gates, quarantine, and the reconciliation invariant
# MAGIC (`bronze_rows == silver_rows + quarantine_rows`). Re-running this notebook on the same
# MAGIC data/day must be a no-op in Bronze (idempotent batch_id) and produce identical row
# MAGIC counts everywhere — that's the "retry safety" proof for the reviewer checklist.
# MAGIC
# MAGIC Run `01_setup_and_data_gen` first.

# COMMAND ----------

import sys
import os

notebook_path = (
    dbutils.notebook.entry_point.getDbutils().notebook().getContext().notebookPath().get()
)
project_root_ws_path = "/Workspace" + os.path.dirname(os.path.dirname(notebook_path))
sys.path.insert(0, os.path.join(project_root_ws_path, "src"))

import uuid
from datetime import datetime

from pipelines.bronze_ingest import ingest_all
from pipelines.silver_transform import transform_all
from pipelines.gold_publish import publish_all
from pipelines.dq_gates import QualityGateError

CATALOG = "mourya_s"
BANKING_SCHEMA = "banking"
GUARD_SCHEMA = "schema_guard"
VOLUME_PATH = f"/Volumes/{CATALOG}/{BANKING_SCHEMA}/source_files"

run_id = str(uuid.uuid4())
print(f"run_id = {run_id}")

# COMMAND ----------

def audit(action: str, obj: str, outcome: str, detail: str) -> None:
    detail_escaped = detail.replace("'", "''")
    spark.sql(
        f"""
        INSERT INTO {CATALOG}.{GUARD_SCHEMA}.audit_log
        VALUES ('{run_id}', current_timestamp(), 'framework', '{action}', '{obj}', '{outcome}', '{detail_escaped}')
        """
    )

# COMMAND ----------

# MAGIC %md ## Bronze: raw ingestion (idempotent)

# COMMAND ----------

bronze_results = ingest_all(spark, dbutils, VOLUME_PATH)
for r in bronze_results:
    print(r)
audit("BRONZE_INGEST", f"{CATALOG}.{BANKING_SCHEMA}", "SUCCESS", str(bronze_results))

# COMMAND ----------

# MAGIC %md ## Silver: validate, dedup, quarantine rejects

# COMMAND ----------

silver_results = transform_all(spark, run_id)
for r in silver_results:
    print(r)
    assert r["reconciled"], f"Reconciliation invariant FAILED for {r['table']}: {r}"
audit("SILVER_TRANSFORM", f"{CATALOG}.{BANKING_SCHEMA}", "SUCCESS", str(silver_results))

# COMMAND ----------

# MAGIC %md ## Gold: curated, aggregated, BI-ready (gated on reconciliation)

# COMMAND ----------

try:
    gold_results = publish_all(spark, silver_results)
    for r in gold_results:
        print(r)
    audit("GOLD_PUBLISH", f"{CATALOG}.{BANKING_SCHEMA}", "SUCCESS", str(gold_results))
except QualityGateError as e:
    audit("GOLD_PUBLISH", f"{CATALOG}.{BANKING_SCHEMA}", "FAILURE", str(e))
    raise

# COMMAND ----------

# MAGIC %md ## Summary

# COMMAND ----------

print("Happy path complete.")
print(f"run_id = {run_id}")
for r in silver_results:
    print(
        f"  {r['table']}: bronze={r['bronze_rows']} silver={r['silver_rows']} "
        f"quarantine={r['quarantine_rows']} reconciled={r['reconciled']}"
    )

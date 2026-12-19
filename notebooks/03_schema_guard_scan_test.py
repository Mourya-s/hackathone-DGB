# Databricks notebook source
# MAGIC %md
# MAGIC # WP3 verification — Schema Guard scan over the live Bronze/Silver/Gold tables
# MAGIC First run: expect every table to be NEW (first time scanned).
# MAGIC Second run (no schema change in between): expect every table to be NO_CHANGE.
# MAGIC This notebook is a verification harness for WP3, not the final demo notebook
# MAGIC (that's `03_schema_guard_demo.ipynb` in a later work package).

# COMMAND ----------

import os
import sys
import uuid

notebook_path = (
    dbutils.notebook.entry_point.getDbutils().notebook().getContext().notebookPath().get()
)
project_root_ws_path = "/Workspace" + os.path.dirname(os.path.dirname(notebook_path))
sys.path.insert(0, os.path.join(project_root_ws_path, "src"))

from schema_guard.scan import scan_all

TABLES = [
    "mourya_s.banking.bronze_accounts",
    "mourya_s.banking.bronze_transactions",
    "mourya_s.banking.bronze_partners",
    "mourya_s.banking.silver_accounts",
    "mourya_s.banking.silver_transactions",
    "mourya_s.banking.silver_partners",
    "mourya_s.banking.gold_customer_360",
    "mourya_s.banking.gold_daily_txn_summary",
    "mourya_s.banking.gold_risk_exposure",
]

run_id = str(uuid.uuid4())
print(f"run_id = {run_id}")

# COMMAND ----------

results = scan_all(spark, TABLES, run_id)
for r in results:
    print(f"{r['table']}: status={r['status']} change_type={r['change_type']}")

# COMMAND ----------

# MAGIC %md ## Verify schema_registry and schema_history reflect this scan

# COMMAND ----------

display(spark.sql("SELECT * FROM mourya_s.schema_guard.schema_registry ORDER BY table_name"))

# COMMAND ----------

display(
    spark.sql(
        "SELECT table_name, schema_version, change_type, detected_ts FROM mourya_s.schema_guard.schema_history ORDER BY table_name, schema_version"
    )
)

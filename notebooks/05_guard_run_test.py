# Databricks notebook source
# MAGIC %md
# MAGIC # WP5 verification — guard.run() end to end
# MAGIC Injects a real schema change on `silver_accounts` (adds a column), then calls
# MAGIC `guard.run()` to exercise scan -> lineage -> impact -> anomaly -> narrate -> persist
# MAGIC in one pass, with no AI model connected (default template mode).
# MAGIC
# MAGIC This is a WP5-only verification harness, not the final fault-injection demo
# MAGIC notebook (that is a later work package).

# COMMAND ----------

import os
import sys

notebook_path = (
    dbutils.notebook.entry_point.getDbutils().notebook().getContext().notebookPath().get()
)
project_root_ws_path = "/Workspace" + os.path.dirname(os.path.dirname(notebook_path))
sys.path.insert(0, os.path.join(project_root_ws_path, "src"))

from schema_guard.guard import run as guard_run

TABLE = "mourya_s.banking.silver_accounts"
static_config_path = os.path.join(project_root_ws_path, "config", "tables.yaml")

# COMMAND ----------

# MAGIC %md ## Inject a real schema change: add a column to silver_accounts

# COMMAND ----------

spark.sql(f"ALTER TABLE {TABLE} ADD COLUMN risk_flag STRING")
print(f"Added column risk_flag to {TABLE}")

# COMMAND ----------

# MAGIC %md ## Run guard.run() — no job_id, no model_config (pure template mode)

# COMMAND ----------

result = guard_run(
    spark,
    table_name=TABLE,
    job_id=None,
    static_config_path=static_config_path,
    layer="silver",
    sla_breached=False,
    model_config=None,
)

if result is None:
    print("guard.run() returned None (NO_CHANGE) — unexpected given the injected ALTER TABLE.")
else:
    print(f"incident_id = {result['incident_id']}")
    print(f"lineage_mode = {result['lineage_mode']}")
    print(f"impact_score = {result['impact_score']}")
    print(f"anomaly_score = {result['anomaly_score']}")
    print(f"risk_score = {result['risk_score']}")
    print(f"priority = {result['priority']}")
    print(f"narration_source = {result['narration_source']}")
    print()
    print("Narrative:")
    print(result["narrative"])

# COMMAND ----------

# MAGIC %md ## Verify the incident was persisted to impact_reports

# COMMAND ----------

display(
    spark.sql(
        "SELECT incident_id, changed_table, impact_score, risk_score, priority, status "
        "FROM mourya_s.schema_guard.impact_reports ORDER BY created_ts DESC LIMIT 5"
    )
)

# COMMAND ----------

# MAGIC %md ## Cleanup: rebuild silver_accounts from Bronze, undoing the injected column
# MAGIC `ALTER TABLE ... DROP COLUMN` needs column-mapping mode enabled on this table, which
# MAGIC it doesn't have — simplest clean revert is to re-run the Silver transform, which
# MAGIC rewrites the table from Bronze without the injected `risk_flag` column.

# COMMAND ----------

from pipelines.silver_transform import transform_accounts
import uuid as _uuid

spark.sql(f"DROP TABLE IF EXISTS {TABLE}")
transform_accounts(spark, run_id=str(_uuid.uuid4()))
print(f"Reverted: rebuilt {TABLE} from Bronze (risk_flag no longer present)")

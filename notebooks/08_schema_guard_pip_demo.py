# Databricks notebook source
# MAGIC %md
# MAGIC # Schema Guard — Pip Install Demo
# MAGIC
# MAGIC This notebook shows how to use Schema Guard as a **pip-installed library**
# MAGIC on any Databricks workspace, with any catalog and any tables.
# MAGIC
# MAGIC ## Step 1: Install from the wheel

# COMMAND ----------

# Install the wheel (upload it to a Volume or DBFS first)
# %pip install /Volumes/<catalog>/<schema>/source_files/schema_guard-0.1.0-py3-none-any.whl

# For this demo, we install from the workspace files path:
%pip install /Workspace/Users/mourya.s@diggibyte.com/schema_guard/dist/schema_guard-0.1.0-py3-none-any.whl

# COMMAND ----------

dbutils.library.restartPython()

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 2: Configure & Setup

# COMMAND ----------

import schema_guard

# Point Schema Guard at YOUR catalog — change this to your own
schema_guard.configure(catalog="mourya_s", guard_schema="schema_guard")

# Create metadata tables (safe to re-run, uses IF NOT EXISTS)
schema_guard.setup(spark)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 3: Scan Any Table for Schema Changes
# MAGIC
# MAGIC Just pass the fully-qualified table name. Schema Guard fingerprints
# MAGIC the schema with SHA-256, diffs against the last known state, and
# MAGIC persists the result.

# COMMAND ----------

# Scan a single table
result = schema_guard.scan(spark, "mourya_s.banking.bronze_transactions")
print(f"Table: {result['table']}")
print(f"Status: {result['status']}")
print(f"Change type: {result['change_type']}")

if result['changes']:
    for c in result['changes']:
        print(f"  → {c.change_type}: {c.column_name} ({c.evidence})")

# COMMAND ----------

# Scan multiple tables at once
tables = [
    "mourya_s.banking.bronze_accounts",
    "mourya_s.banking.silver_accounts",
    "mourya_s.banking.gold_customer_360",
]
results = schema_guard.scan_all(spark, tables, run_id="demo-scan-001")
for r in results:
    print(f"{r['table']}: {r['status']} ({r['change_type']})")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 4: Full Guard Pass (Scan + Lineage + Impact + Risk + Narrative)
# MAGIC
# MAGIC `schema_guard.guard()` does everything in one call:
# MAGIC scan → lineage discovery → blast radius → anomaly/risk scoring → incident narrative.

# COMMAND ----------

import os
# Path to tables.yaml for static lineage fallback (when system.access is unavailable)
config_path = "/Workspace/Users/mourya.s@diggibyte.com/schema_guard/config/tables.yaml"

incident = schema_guard.guard(
    spark,
    table_name="mourya_s.banking.bronze_transactions",
    static_config_path=config_path,
    layer="bronze",
)

if incident:
    print(f"🚨 Incident: {incident['incident_id']}")
    print(f"   Priority: {incident['priority']}")
    print(f"   Impact:   {incident['impact_score']:.2f}")
    print(f"   Risk:     {incident['risk_score']:.2f}")
    print(f"   Lineage:  {incident['lineage_mode']}")
    print(f"\n{incident['narrative']}")
else:
    print("No schema change detected — nothing to report.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 5: Optional — Add AI Narration
# MAGIC
# MAGIC By default, Schema Guard uses a deterministic template (zero network calls).
# MAGIC To add AI polish, pass a `ModelConfig`:

# COMMAND ----------

# UNCOMMENT to enable AI narration (uses your workspace's Foundation Model API):
#
# from schema_guard.narrator import ModelConfig
#
# ai_config = ModelConfig(
#     provider="databricks_ai_query",
#     model_name="system.ai.claude-sonnet-5-5",  # or any model in your workspace
#     endpoint_url=None,   # None = workspace model
#     token=None,           # None = workspace auth
# )
#
# incident = schema_guard.guard(
#     spark,
#     table_name="mourya_s.banking.bronze_transactions",
#     model_config=ai_config,
# )

print("AI narration is opt-in. Uncomment the cell above to try it.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 6: Check the Metadata Tables
# MAGIC
# MAGIC Everything Schema Guard does is persisted. Query the metadata tables directly:

# COMMAND ----------

# Schema registry — current state of all tracked tables
display(spark.sql("SELECT * FROM mourya_s.schema_guard.schema_registry ORDER BY last_checked_ts DESC"))

# COMMAND ----------

# Schema history — every change ever detected
display(spark.sql("SELECT table_name, schema_version, change_type, detected_ts FROM mourya_s.schema_guard.schema_history ORDER BY detected_ts DESC"))

# COMMAND ----------

# Impact reports — incidents with risk scores and narratives
display(spark.sql("SELECT incident_id, changed_table, priority, impact_score, risk_score, status FROM mourya_s.schema_guard.impact_reports ORDER BY created_ts DESC"))

# COMMAND ----------

# Audit log — full trail of every action
display(spark.sql("SELECT * FROM mourya_s.schema_guard.audit_log ORDER BY ts DESC LIMIT 20"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## How to Use on Your Own Tables
# MAGIC
# MAGIC ```python
# MAGIC import schema_guard
# MAGIC
# MAGIC # 1. Configure once
# MAGIC schema_guard.configure(catalog="your_catalog", guard_schema="schema_guard")
# MAGIC schema_guard.setup(spark)
# MAGIC
# MAGIC # 2. Scan any table
# MAGIC result = schema_guard.scan(spark, "your_catalog.your_schema.your_table")
# MAGIC
# MAGIC # 3. Full guard pass with job tracking
# MAGIC incident = schema_guard.guard(
# MAGIC     spark,
# MAGIC     table_name="your_catalog.your_schema.your_table",
# MAGIC     job_id=12345,  # optional — ties the incident to a Databricks Job
# MAGIC )
# MAGIC
# MAGIC # That's it. No config files needed if system.access lineage is available.
# MAGIC # Schema Guard auto-discovers downstream dependencies from Unity Catalog.
# MAGIC ```

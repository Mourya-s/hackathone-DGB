# Databricks notebook source
# MAGIC %md
# MAGIC # WP4 verification — Lineage discovery + impact analysis
# MAGIC Tries `system.access.table_lineage` first, falls back to `config/tables.yaml`'s
# MAGIC static dependency map if no edges are found (this account does not have
# MAGIC `USE SCHEMA` on `system.access` as of 2026-12-19 — expect the fallback to fire).
# MAGIC Persists the result to `dependency_map`, then runs blast-radius + impact scoring
# MAGIC against a simulated schema change on `silver_transactions`.

# COMMAND ----------

import os
import sys
import uuid

notebook_path = (
    dbutils.notebook.entry_point.getDbutils().notebook().getContext().notebookPath().get()
)
project_root_ws_path = "/Workspace" + os.path.dirname(os.path.dirname(notebook_path))
sys.path.insert(0, os.path.join(project_root_ws_path, "src"))

from schema_guard.lineage import discover_edges, load_edges_from_dependency_map, persist_edges
from schema_guard.impact import blast_radius_with_severity, impact_score

run_id = str(uuid.uuid4())
static_config_path = os.path.join(project_root_ws_path, "config", "tables.yaml")

# COMMAND ----------

# MAGIC %md ## Discover and persist lineage edges

# COMMAND ----------

edges, mode_used = discover_edges(spark, "mourya_s.banking.", static_config_path)
print(f"mode_used = {mode_used}, edges discovered = {len(edges)}")
for e in edges:
    print(f"  {e.source} -> {e.target} ({e.detection_mode}, confidence={e.confidence})")

persist_edges(spark, edges)

spark.sql(
    f"""
    INSERT INTO mourya_s.schema_guard.audit_log
    VALUES ('{run_id}', current_timestamp(), 'framework', 'LINEAGE_DISCOVERY',
            'mourya_s.banking', 'SUCCESS', 'mode_used={mode_used}, edge_count={len(edges)}')
    """
)

# COMMAND ----------

# MAGIC %md ## Verify dependency_map was persisted correctly

# COMMAND ----------

display(spark.sql("SELECT * FROM mourya_s.schema_guard.dependency_map ORDER BY source_table, target_table"))

# COMMAND ----------

# MAGIC %md ## Blast radius + impact score for a simulated change on silver_transactions

# COMMAND ----------

persisted_edges = load_edges_from_dependency_map(spark)
changed_table = "mourya_s.banking.silver_transactions"

radius = blast_radius_with_severity(changed_table, persisted_edges)
print(f"Blast radius for {changed_table}:")
for table, info in radius.items():
    print(f"  {table}: hops={info['hops']}, severity={info['severity']}")

# Simulate a TYPE_CHANGE on a silver (criticality=0.7) table, no SLA breach yet.
score = impact_score(["TYPE_CHANGE"], radius, "silver", sla_breached=False)
print(f"\nimpact_score = {score}")

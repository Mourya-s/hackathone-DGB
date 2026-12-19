-- Databricks notebook source
-- MAGIC %md
-- MAGIC # Schema Guard — Dashboard Dataset Queries
-- MAGIC Six queries, one per plan Section 7 panel. Run each cell once to confirm it
-- MAGIC returns non-empty results against the live metadata tables, THEN build the
-- MAGIC actual Databricks SQL Dashboard from these exact queries (publish each as a
-- MAGIC dataset/query in Databricks SQL, then add a visualization per panel).

-- COMMAND ----------

-- MAGIC %md ## Panel 1 — Pipeline Health Overview
-- MAGIC Status per table from schema_registry + latest DQ pass + freshness.

-- COMMAND ----------

SELECT
  r.table_name,
  r.status AS schema_status,
  r.last_checked_ts,
  COALESCE(dq.dq_pass_rate, 1.0) AS dq_pass_rate_last_run
FROM mourya_s.schema_guard.schema_registry r
LEFT JOIN (
  SELECT
    table_name,
    AVG(CASE WHEN passed THEN 1.0 ELSE 0.0 END) AS dq_pass_rate
  FROM mourya_s.schema_guard.dq_results
  WHERE run_id = (SELECT run_id FROM mourya_s.schema_guard.dq_results ORDER BY checked_ts DESC LIMIT 1)
  GROUP BY table_name
) dq ON dq.table_name = r.table_name
ORDER BY r.table_name;

-- COMMAND ----------

-- MAGIC %md ## Panel 2 — Schema Change Timeline
-- MAGIC schema_history versions per table, colored by change_type in the viz layer.

-- COMMAND ----------

SELECT
  table_name,
  schema_version,
  change_type,
  detected_ts
FROM mourya_s.schema_guard.schema_history
ORDER BY table_name, schema_version;

-- COMMAND ----------

-- MAGIC %md ## Panel 3 — Impact Blast Radius
-- MAGIC impact_reports.blast_radius rendered as a flattened table (adjacency grid;
-- MAGIC a real graph viz is stretch per the plan, this is the guaranteed table form).

-- COMMAND ----------

SELECT
  incident_id,
  changed_table,
  priority,
  impact_score,
  blast_radius,
  created_ts
FROM mourya_s.schema_guard.impact_reports
ORDER BY created_ts DESC;

-- COMMAND ----------

-- MAGIC %md ## Panel 4 — Data Quality Trends
-- MAGIC dq_results pass rates and quarantine volumes over time.

-- COMMAND ----------

SELECT
  run_id,
  table_name,
  check_name,
  passed,
  failed_rows,
  checked_ts
FROM mourya_s.schema_guard.dq_results
ORDER BY checked_ts DESC;

-- COMMAND ----------

-- MAGIC %md ### Panel 4b — Quarantine volume by table and reason

-- COMMAND ----------

SELECT
  source_table,
  rejection_reason,
  check_name,
  COUNT(*) AS quarantined_rows
FROM mourya_s.banking.quarantine
GROUP BY source_table, rejection_reason, check_name
ORDER BY quarantined_rows DESC;

-- COMMAND ----------

-- MAGIC %md ## Panel 5 — Anomaly & Risk Scores
-- MAGIC anomaly_scores table + top-5 riskiest open incidents.

-- COMMAND ----------

SELECT
  table_name,
  anomaly_score,
  method,
  scored_ts
FROM mourya_s.schema_guard.anomaly_scores
ORDER BY scored_ts DESC;

-- COMMAND ----------

SELECT
  incident_id,
  changed_table,
  risk_score,
  priority,
  status
FROM mourya_s.schema_guard.impact_reports
ORDER BY risk_score DESC
LIMIT 5;

-- COMMAND ----------

-- MAGIC %md ## Panel 6 — Incident Feed
-- MAGIC impact_reports cards: severity, status, priority, narrative preview.

-- COMMAND ----------

SELECT
  incident_id,
  changed_table,
  priority,
  status,
  LEFT(narrative, 200) AS narrative_preview,
  created_ts
FROM mourya_s.schema_guard.impact_reports
ORDER BY created_ts DESC;

-- COMMAND ----------

-- MAGIC %md ## Freshness alert source query
-- MAGIC Feeds a Databricks SQL Alert: fires when any Bronze table's most recent
-- MAGIC ingestion is older than its configured SLA (config/tables.yaml freshness_sla_minutes).
-- MAGIC Create the alert in Databricks SQL UI against this exact query, condition:
-- MAGIC `minutes_since_last_ingestion > freshness_sla_minutes` evaluating to > 0 rows.

-- COMMAND ----------

SELECT
  'mourya_s.banking.bronze_accounts' AS table_name,
  60 AS freshness_sla_minutes,
  TIMESTAMPDIFF(MINUTE, (SELECT MAX(_ingestion_ts) FROM mourya_s.banking.bronze_accounts), current_timestamp()) AS minutes_since_last_ingestion
UNION ALL
SELECT
  'mourya_s.banking.bronze_transactions',
  30,
  TIMESTAMPDIFF(MINUTE, (SELECT MAX(_ingestion_ts) FROM mourya_s.banking.bronze_transactions), current_timestamp())
UNION ALL
SELECT
  'mourya_s.banking.bronze_partners',
  120,
  TIMESTAMPDIFF(MINUTE, (SELECT MAX(_ingestion_ts) FROM mourya_s.banking.bronze_partners), current_timestamp());

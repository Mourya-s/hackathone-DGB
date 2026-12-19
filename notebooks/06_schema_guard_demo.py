# Databricks notebook source
# MAGIC %md
# MAGIC # Schema Guard — End-to-End Demo
# MAGIC **Banking scenario: a partner feed silently renames `txn_id` to `transaction_id`.**
# MAGIC
# MAGIC Flow: inject fault -> run pipeline -> detect -> analyze impact -> suggest fix ->
# MAGIC human approves/rejects -> safely apply to a git branch -> validate -> audit trail.
# MAGIC
# MAGIC Run `01_setup_and_data_gen` and `02_pipeline_happy_path` first, so there is a clean
# MAGIC baseline registered in `schema_registry` before this notebook injects the fault.
# MAGIC
# MAGIC **Safety guarantees demonstrated in this run:**
# MAGIC - No production table is ever auto-modified — only a *source code* fix is proposed, and only on a new git branch.
# MAGIC - The Data Quality pipeline (Bronze/Silver/Gold, quarantine, reconciliation) is untouched by any of this — Schema Guard observes it, never edits it.
# MAGIC - Every step writes to `audit_log`; nothing happens silently.

# COMMAND ----------

import os
import sys

notebook_path = (
    dbutils.notebook.entry_point.getDbutils().notebook().getContext().notebookPath().get()
)
project_root_ws_path = "/Workspace" + os.path.dirname(os.path.dirname(notebook_path))
sys.path.insert(0, os.path.join(project_root_ws_path, "src"))

CATALOG = "mourya_s"
BANKING_SCHEMA = "banking"
VOLUME_PATH = f"/Volumes/{CATALOG}/{BANKING_SCHEMA}/source_files"
static_config_path = os.path.join(project_root_ws_path, "config", "tables.yaml")

# COMMAND ----------

# MAGIC %md ## Step 1 — Inject the fault
# MAGIC Renames `txn_id` -> `transaction_id` in the transactions source files on the Volume.
# MAGIC This simulates a partner system changing a column name without notice.

# COMMAND ----------

from jobs.inject_fault import inject

changed_files = inject(spark, dbutils, VOLUME_PATH)
print(f"Fault injected in: {changed_files}" if changed_files else "Fault already injected (idempotent no-op).")

# COMMAND ----------

# MAGIC %md ## Step 2 — Run the data pipeline (Bronze -> Silver -> Gold)
# MAGIC The DQ pipeline runs exactly as it would on any day — Schema Guard does not
# MAGIC interfere with it. `mergeSchema=true` on Bronze tolerates the renamed column
# MAGIC arriving; Silver's `txn_id`-keyed logic will now silently miss the real column
# MAGIC until the fix is applied — that mismatch is what Schema Guard is about to catch.

# COMMAND ----------

from pipelines.bronze_ingest import ingest_all

bronze_results = ingest_all(spark, dbutils, VOLUME_PATH)
for r in bronze_results:
    print(r)

# COMMAND ----------

# MAGIC %md ## Step 3 — Detect: run Schema Guard on the affected table

# COMMAND ----------

from schema_guard.guard import run as guard_run

result = guard_run(
    spark,
    table_name=f"{CATALOG}.{BANKING_SCHEMA}.bronze_transactions",
    job_id=None,
    static_config_path=static_config_path,
    layer="bronze",
    sla_breached=False,
    model_config=None,  # template mode -- no AI model connected for this run
)

if result is None:
    dbutils.notebook.exit(
        "No change detected against the currently registered baseline. This means either "
        "the fault was not actually injected, or bronze_transactions' registered schema "
        "already reflects the renamed column from an earlier rehearsal. Re-run "
        "03_schema_guard_scan_test (or otherwise reset the schema_registry baseline for "
        "bronze_transactions back to the pre-fault schema) before retrying this notebook."
    )

print(f"incident_id = {result['incident_id']}")
print(f"priority = {result['priority']} | impact_score = {result['impact_score']} | "
      f"anomaly_score = {result['anomaly_score']} | risk_score = {result['risk_score']}")
print()
print("Narrative (grounded in the metadata above, no invented facts):")
print(result["narrative"])

# COMMAND ----------

# MAGIC %md ## Step 4 — Analyze impact: blast radius (already computed inside guard.run())
# MAGIC Shown again here as its own panel, the way the dashboard will present it.

# COMMAND ----------

display(
    spark.sql(
        f"""
        SELECT incident_id, changed_table, blast_radius, impact_score, risk_score, priority, status
        FROM {CATALOG}.schema_guard.impact_reports
        WHERE incident_id = '{result['incident_id']}'
        """
    )
)

# COMMAND ----------

# MAGIC %md ## Step 5 — Suggest a fix (only if the detected change is a PROBABLE_RENAME)
# MAGIC AutoFix scans `src/pipelines/*.py` ONLY, and only rewrites quoted string-literal
# MAGIC occurrences of the old column name — never a bare Python identifier, never a file
# MAGIC outside that directory, never a production table.
# MAGIC
# MAGIC **Note on where "apply" happens:** this Workspace folder is a plain synced
# MAGIC directory, not a git-backed Databricks Repo, so there is no git history here to
# MAGIC branch from. The preview below is built and shown here (against the live,
# MAGIC synced source), but the actual "create a branch, commit, validate with pytest"
# MAGIC step (Step 7) runs locally against the real git repository — the same way a
# MAGIC human would review a generated diff before it becomes a PR. This notebook's job
# MAGIC is detect -> analyze -> preview -> capture the human's decision; the decision is
# MAGIC what step 7 (run outside Databricks) acts on.

# COMMAND ----------

from schema_guard.autofix import build_fix_preview, render_preview_text

REPO_ROOT = project_root_ws_path  # the synced project root in the Workspace

preview = build_fix_preview(REPO_ROOT, old_column="txn_id", new_column="transaction_id")
print(render_preview_text(preview))

# COMMAND ----------

# MAGIC %md ## Step 6 — Human approval gate
# MAGIC Set the widget below to `APPROVE` to proceed, or leave it at `REJECT` (the default).
# MAGIC Nothing in Step 7 runs unless this is explicitly set to APPROVE.

# COMMAND ----------

from schema_guard.approval import create_approval_widget, read_approval_decision, record_decision

create_approval_widget(dbutils)
print("Set the 'AutoFix decision' widget above to APPROVE, then re-run from the next cell.")

# COMMAND ----------

decision = read_approval_decision(dbutils, approver="mourya.s@diggibyte.com")
print(f"Decision read from widget: {decision.decision}")

record_decision(
    spark, run_id=result["incident_id"], incident_id=result["incident_id"], decision=decision,
    detail=f"Proposed fix: txn_id -> transaction_id in {len(preview.files_affected)} file(s)",
)

# COMMAND ----------

# MAGIC %md ## Step 7 — Safely apply (only on APPROVE)
# MAGIC This step runs OUTSIDE Databricks, against the real git repository, using
# MAGIC `src/jobs/run_autofix_apply.py incident_id=<id>` with the SAME incident_id printed
# MAGIC above — it reads this notebook's recorded decision from `audit_log` before doing
# MAGIC anything, so it never applies a fix that was not actually approved here.
# MAGIC
# MAGIC Print the incident_id so it can be copied into that command:

# COMMAND ----------

print(f"incident_id for the local apply step: {result['incident_id']}")
print(f"decision recorded: {decision.decision}")

# COMMAND ----------

# MAGIC %md ## Step 8 — Revert the fault (so the next rehearsal starts clean)

# COMMAND ----------

from jobs.inject_fault import revert

reverted_files = revert(spark, dbutils, VOLUME_PATH)
print(f"Reverted: {reverted_files}" if reverted_files else "Already reverted.")

# COMMAND ----------

# MAGIC %md ## Audit trail for this incident

# COMMAND ----------

display(
    spark.sql(
        f"""
        SELECT ts, actor, action, object, outcome, detail
        FROM {CATALOG}.schema_guard.audit_log
        WHERE object = '{result["incident_id"]}' OR run_id = '{result["incident_id"]}'
        ORDER BY ts
        """
    )
)

# Schema Guard — Demo Script

**Estimated runtime: 5–7 minutes** (including cluster startup)

## Pre-Demo Checklist

1. Databricks workspace open in browser (`https://diggibyte.databricks.com`)
2. Terminal with `databricks` CLI configured (profile `diggibyte`)
3. Local repo clean: `git status` → "nothing to commit"
4. SQL warehouse `mourya_s` running (or will auto-start on first query)

## Step 0: Reset to Clean State (if needed)

Only needed if tables have leftover data from prior test runs:

```bash
databricks jobs submit --profile diggibyte --json '{
  "run_name": "reset-setup",
  "tasks": [{"task_key": "setup", "notebook_task": {
    "notebook_path": "/Users/mourya.s@diggibyte.com/schema_guard/notebooks/01_setup_and_data_gen"
  }, "new_cluster": {"spark_version": "15.4.x-scala2.12", "num_workers": 0,
    "node_type_id": "Standard_DS3_v2"}}]
}'
```

Wait for it to finish (synchronous — do not use `--no-wait`).

## Step 1: Show the Medallion Pipeline (2 min)

**Talk track**: "We have a standard medallion architecture — Bronze is append-only raw data, Silver is deduplicated and validated, Gold is curated business views. Let me run the pipeline."

```bash
databricks jobs submit --profile diggibyte --json '{
  "run_name": "happy-path",
  "tasks": [{"task_key": "pipeline", "notebook_task": {
    "notebook_path": "/Users/mourya.s@diggibyte.com/schema_guard/notebooks/02_pipeline_happy_path"
  }, "new_cluster": {"spark_version": "15.4.x-scala2.12", "num_workers": 0,
    "node_type_id": "Standard_DS3_v2"}}]
}'
```

**While waiting** (~90s cluster startup): show the dashboard ("Schema Guard Overview" in the workspace) — the KPI tiles show tables tracked, incidents, quarantine volume.

**Key numbers to mention**:
- Bronze: 503 accounts, 5000 transactions, 200 partners (raw, includes dupes + invalids)
- Silver: 495 accounts, 4980 transactions, 200 partners (deduped + validated)
- Quarantine: 28 rows (8 account dupes/invalids + 20 invalid-currency transactions)
- Reconciliation: `bronze = silver + quarantine` for every table — no silent data loss

## Step 2: Register Schema Baselines (1 min)

**Talk track**: "Schema Guard fingerprints every table's schema with SHA-256. This is our baseline — any future change gets detected instantly."

```bash
databricks jobs submit --profile diggibyte --json '{
  "run_name": "scan-baseline",
  "tasks": [{"task_key": "scan", "notebook_task": {
    "notebook_path": "/Users/mourya.s@diggibyte.com/schema_guard/notebooks/03_schema_guard_scan_test"
  }, "new_cluster": {"spark_version": "15.4.x-scala2.12", "num_workers": 0,
    "node_type_id": "Standard_DS3_v2"}}]
}'
```

## Step 3: The Demo — Detect, Analyze, Fix (3 min)

**Talk track**: "Now imagine an upstream team renames `txn_id` to `transaction_id` in the source CSV. Schema Guard detects this, traces downstream impact, suggests a safe code fix, and waits for human approval before touching anything."

```bash
databricks jobs submit --profile diggibyte --json '{
  "run_name": "schema-guard-demo",
  "tasks": [{"task_key": "demo", "notebook_task": {
    "notebook_path": "/Users/mourya.s@diggibyte.com/schema_guard/notebooks/06_schema_guard_demo",
    "base_parameters": {"autofix_decision": "APPROVE"}
  }, "new_cluster": {"spark_version": "15.4.x-scala2.12", "num_workers": 0,
    "node_type_id": "Standard_DS3_v2"}}]
}'
```

**While running**, open the notebook output in the browser and walk through each cell:

1. **Fault injected**: `txn_id` renamed to `transaction_id` in source CSVs
2. **Bronze re-ingested**: new schema detected automatically
3. **Guard.run() fires**: detects `PROBABLE_RENAME`, scores impact (0.42), risk (0.43), priority P2
4. **Downstream blast radius**: Silver transactions → all 3 Gold tables affected (1 hop, HIGH severity)
5. **Incident narrative**: fully grounded, every claim cites a field — deterministic template, no AI needed
6. **AutoFix preview**: shows exactly which 3 string-literal references in `silver_transform.py` would change
7. **Approval gate**: widget defaults to REJECT — we passed APPROVE via `base_parameters`
8. **Audit trail**: every decision recorded in `audit_log`

## Step 4: Apply the Fix Locally (1 min)

**Talk track**: "The fix runs against a git branch — never the working tree, never production."

```bash
python src/jobs/run_autofix_apply.py \
  --incident-id <id-from-notebook-output> \
  --profile diggibyte
```

Show:
- New branch created: `autofix/SG-<id>-txn_id-rename`
- 3-line diff: only quoted `"txn_id"` string literals changed
- Full test suite passed on the branch
- `master` is untouched: `git diff master -- src/pipelines/silver_transform.py`

## Step 5: Show the Dashboard (30s)

Open "Schema Guard Overview" in the browser:
- **KPI tiles**: tables tracked, open incidents, quarantine volume, DQ failures
- **Pie chart**: incidents by priority
- **Bar charts**: DQ pass/fail, quarantine by table, anomaly scores
- **Detail tables**: pipeline health, schema timeline, blast radius, incident feed

## Fallback: Static Config Mode

**Talk track**: "If your workspace doesn't grant `system.access` permissions, Schema Guard falls back to a YAML-configured dependency map — the detection mode is always visible in the audit trail as STATIC_CONFIG vs SYSTEM_LINEAGE."

This is what actually runs in our demo workspace (confirmed: no `USE SCHEMA` on `system.access`). Point to the `mode_used=STATIC_CONFIG` field in the `audit_log` table.

## Q&A Prep

| Question | Answer |
|----------|--------|
| "What if I don't want AI?" | AI is opt-in via `ModelConfig`. Default is a deterministic template — zero network calls, fully grounded. |
| "What about false rename matches?" | Threshold is 0.45 (SequenceMatcher ratio). `txn_id`/`transaction_id` scores 0.50, `account_id`/`risk_tier` scores 0.21. Tunable in `detector.py`. |
| "Does AutoFix touch production?" | Never. It creates a new git branch, runs tests in a disposable worktree, and never auto-merges. |
| "What if system lineage is unavailable?" | Static YAML fallback for pre-mapped tables. For arbitrary jobs, explicit `NO_LINEAGE_AVAILABLE` — no silent guessing. |
| "How does reconciliation work?" | `bronze_rows == silver_rows + quarantine_rows` checked every run. Dupes are quarantined, not dropped. |

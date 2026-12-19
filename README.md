# Schema Guard — Data Lineage & Change Impact for Banking

**DE-068 · Diggibyte AI Day Hackathon**

Schema Guard is a lakehouse-native framework that detects schema changes in a medallion architecture (Bronze → Silver → Gold), traces downstream impact via automatic lineage discovery, scores risk with statistical anomaly detection, and optionally narrates incidents with a pluggable AI model — all without hardcoded credentials or model dependencies.

## Quick Start

### Prerequisites

- Databricks workspace with Unity Catalog enabled
- Python 3.10+, `databricks-cli` configured (`databricks configure --profile <name>`)
- SQL warehouse (serverless recommended)

### 1. Setup & Data Generation

```bash
# Sync the project to your Databricks workspace
databricks sync . /Users/<you>/schema_guard --profile <profile>

# Run the setup notebook (creates schemas, tables, uploads synthetic data)
databricks jobs submit --profile <profile> --json '{
  "run_name": "setup",
  "tasks": [{"task_key": "setup", "notebook_task": {
    "notebook_path": "/Users/<you>/schema_guard/notebooks/01_setup_and_data_gen"
  }, "new_cluster": {"spark_version": "15.4.x-scala2.12", "num_workers": 0,
    "node_type_id": "Standard_DS3_v2"}}]
}'
```

### 2. Run the Medallion Pipeline

```bash
# Bronze → Silver → Gold with DQ gates
databricks jobs submit --profile <profile> --json '{
  "run_name": "happy-path",
  "tasks": [{"task_key": "pipeline", "notebook_task": {
    "notebook_path": "/Users/<you>/schema_guard/notebooks/02_pipeline_happy_path"
  }, "new_cluster": {"spark_version": "15.4.x-scala2.12", "num_workers": 0,
    "node_type_id": "Standard_DS3_v2"}}]
}'
```

### 3. Register Schema Baselines

```bash
databricks jobs submit --profile <profile> --json '{
  "run_name": "scan-baseline",
  "tasks": [{"task_key": "scan", "notebook_task": {
    "notebook_path": "/Users/<you>/schema_guard/notebooks/03_schema_guard_scan_test"
  }, "new_cluster": {"spark_version": "15.4.x-scala2.12", "num_workers": 0,
    "node_type_id": "Standard_DS3_v2"}}]
}'
```

### 4. Run the Full Demo (Detect → Impact → Fix → Approve)

```bash
databricks jobs submit --profile <profile> --json '{
  "run_name": "demo",
  "tasks": [{"task_key": "demo", "notebook_task": {
    "notebook_path": "/Users/<you>/schema_guard/notebooks/06_schema_guard_demo",
    "base_parameters": {"autofix_decision": "APPROVE"}
  }, "new_cluster": {"spark_version": "15.4.x-scala2.12", "num_workers": 0,
    "node_type_id": "Standard_DS3_v2"}}]
}'
```

After the notebook records the approval, apply the fix locally:

```bash
python src/jobs/run_autofix_apply.py --incident-id <id-from-notebook-output> --profile <profile>
```

## Architecture

```
Volume (CSV/JSON)
    │
    ▼
┌──────────┐    ┌──────────┐    ┌──────────┐
│  Bronze   │───▶│  Silver   │───▶│   Gold   │
│ (append)  │    │ (dedup+DQ)│    │(curated) │
└──────────┘    └──────────┘    └──────────┘
    │               │               │
    └───────────────┼───────────────┘
                    ▼
           ┌────────────────┐
           │  Schema Guard  │
           │  Orchestrator  │
           │  (guard.py)    │
           └────────┬───────┘
        ┌───────────┼───────────┐
        ▼           ▼           ▼
   Fingerprint   Lineage    Anomaly
   & Detector    & Impact   & Risk
        │           │           │
        └───────────┼───────────┘
                    ▼
              ┌───────────┐
              │ Narrator   │  ← pluggable AI (optional)
              │ (template) │  ← deterministic default
              └─────┬─────┘
                    ▼
              Incident Card
              + AutoFix Preview
              + Approval Gate
```

## Project Layout

```
config/
  tables.yaml          # Registered tables, SLAs, static dependency map
  dq_rules.yaml        # Per-table DQ rule thresholds
data/
  generate_data.py     # Synthetic banking data generator (seed=68)
notebooks/
  01_setup_and_data_gen.py      # Schema/table DDL + data upload
  02_pipeline_happy_path.py     # Bronze → Silver → Gold orchestrator
  03_schema_guard_scan_test.py  # Baseline scanner
  04_lineage_impact_test.py     # Lineage + impact verification
  05_guard_run_test.py          # Guard orchestrator with injected fault
  06_schema_guard_demo.py       # Full end-to-end demo
  07_dashboard_queries.sql      # Dashboard panel queries
  schema_guard_dashboard.lvdash.json  # Lakeview dashboard spec
src/
  pipelines/
    bronze_ingest.py    # Idempotent append-only Bronze ingest
    silver_transform.py # Dedup + validation + quarantine
    gold_publish.py     # Curated aggregates, gated on reconciliation
    dq_gates.py         # Pure DQ check functions + persistence
  schema_guard/
    fingerprint.py      # SHA-256 schema fingerprinting
    detector.py         # Column-level change detection
    metadata_store.py   # Idempotent MERGE to registry/history
    scan.py             # Scan orchestrator (fingerprint → diff → persist)
    lineage.py          # Lineage discovery (system + static fallback)
    lineage_sources/
      system_lineage.py # Unity Catalog system.access.table_lineage
      static_config.py  # YAML-based fallback
    impact.py           # BFS blast radius + severity + impact score
    anomaly.py          # Z-score anomaly + risk scoring
    narrator.py         # Pluggable AI narrator (template default)
    guard.py            # Main orchestrator: scan → lineage → impact → narrate
    autofix.py          # Safe column-rename fix (branch-only, never auto-merge)
    approval.py         # Notebook widget approval gate
  jobs/
    inject_fault.py     # Reversible fault injection for demos
    run_autofix_apply.py # Local AutoFix apply (reads approval from audit_log)
tests/                  # 58 unit tests (pure functions, no Spark needed)
```

## Key Design Decisions

| Decision | Rationale |
|----------|-----------|
| **Pluggable AI, not fixed** | `ModelConfig(provider, endpoint_url, token, model_name)` — user supplies credentials. Default is a fully grounded deterministic template with zero network calls. |
| **No silent data loss** | `bronze_rows == silver_rows + quarantine_rows` enforced every run. Dedup rejects are quarantined, not dropped. |
| **Lineage: system-first, static-fallback** | `system.access.table_lineage` when available; `config/tables.yaml` only for pre-mapped tables. Job-scoped discovery returns `NO_LINEAGE_AVAILABLE` explicitly rather than guessing. |
| **AutoFix scope** | Only `.py` in `src/pipelines/`, only quoted string literals, only on a new git branch, never auto-merges. |
| **Detection mode is always visible** | Every edge carries `detection_mode` (SYSTEM_LINEAGE vs STATIC_CONFIG) through to `audit_log`. |

## Pluggable AI Narrator

By default, Schema Guard uses a deterministic template — no AI model needed. To enable AI polish:

```python
from src.schema_guard.narrator import ModelConfig

config = ModelConfig(
    provider="databricks_ai_query",   # or "openai_compatible"
    model_name="system.ai.claude-sonnet-5-5",
    endpoint_url=None,                # None for workspace models
    token=None,                       # None for workspace models
)

from src.schema_guard.guard import run
result = run(spark, "silver_transactions", model_config=config)
```

AI narration always falls back to the template on any failure. Every claim in the narrative cites a concrete field; missing evidence renders as literal `EVIDENCE NOT FOUND`.

## Tests

```bash
pip install -e ".[dev]"
pytest -v
```

All tests are pure-function unit tests — no Spark session or Databricks connection required.

## Live Workspace Artifacts

- **Lakeview Dashboard**: "Schema Guard Overview" — 12 widgets (4 KPI counters, 1 pie, 3 bar, 4 detail tables)
- **SQL Alert**: "Schema Guard - Freshness SLA Breach" — evaluates every 15 min
- **Catalog**: `mourya_s.banking` (9 data tables + quarantine), `mourya_s.schema_guard` (9 metadata tables)

## Hackathon Submission

- Problem: DE-068 — Data Lineage and Change Impact (Banking Edition)
- Catalog: `mourya_s`
- SQL Warehouse: `mourya_s`
- Workspace: `https://diggibyte.databricks.com/?o=7474644116043573`

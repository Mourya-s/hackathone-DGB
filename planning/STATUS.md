# DE-068 Schema Guard — Build Status

Live tracker for the hackathon build. Update after each work package. Time budget: 4 hours from kickoff.

## Environment

- Databricks workspace: `https://diggibyte.databricks.com` (profile `diggibyte` in `~/.databrickscfg`, workspace_id `7474644116043573`)
- Catalog: `mourya_s` (NOT `de068` — plan text has been updated to match)
- Schema: `mourya_s.schema_guard` (framework metadata), `mourya_s.banking` (bronze/silver/gold)
- SQL warehouse: `mourya_s` (serverless, 2X-Small)
- GitHub remote: `https://github.com/Mourya-s/hackathone-DGB.git` (origin, not yet pushed)
- AI models available in workspace (opt-in only, none hardcoded as default): `system.ai.claude-opus-5-5`, `system.ai.claude-sonnet-5-5`, `system.ai.claude-haiku-5-5`, `system.ai.gpt-6-3-astra`, `system.ai.gpt-6-2-sol`
- AI budget: $40 total — spend deliberately, prefer deterministic template by default

## Decisions locked in

- Catalog renamed `de068` → `mourya_s` throughout `planning/plan (2).md`.
- AI narrator is **pluggable, not fixed**: `ModelConfig(provider, endpoint_url, token, model_name, ...)` supplied by the caller. Default (`model_config=None`) is the deterministic template — first-class, no warning banner. No credentials or model name are ever hardcoded into the framework.
- Sync method: push files/notebooks to the Databricks workspace via CLI (`profile diggibyte`) after each work package completes, not a manual end-of-build upload.
- Old `src/hackathon_tool` placeholder stub is being replaced by the real `src/schema_guard/` + `src/pipelines/` layout from the plan.

## Work package tracker

| # | Package | Status | Notes |
|---|---------|--------|-------|
| WP1 | Scaffolding + synthetic data + metadata DDL | DONE | See below |
| WP2 | Medallion happy path (bronze/silver/gold, DQ gates, idempotency) | NOT STARTED | |
| WP3 | Fingerprint + change detector + metadata store | NOT STARTED | |
| WP4 | Lineage (system tables) + impact/blast radius | NOT STARTED | |
| WP5 | Risk scoring + narrator (template + pluggable AI) + orchestrator | NOT STARTED | |
| WP6 | Fault injection + demo notebook + dashboard queries + alert | NOT STARTED | |
| WP7 | Evidence, docs, rehearsal | NOT STARTED | |

### WP1 detail — verified live against the workspace, not just written

- Removed placeholder `src/hackathon_tool` stub (unrelated starter template).
- Created `config/tables.yaml` (registered tables, criticality, SLA, audit-column exclusion list, static fallback dependency map) and `config/dq_rules.yaml` (per-table DQ rule thresholds).
- Created `data/generate_data.py` — synthetic accounts (500 + 3 dupes = 503 rows), transactions (4500 + 500 late-arriving = 5000 rows), partners v1/v2 feed (200 records, `fee`→`fee_amount` + `risk_tier` schema evolution). Seed=68. Verified row counts match spec by running it.
- Created `notebooks/01_setup_and_data_gen.py` (Databricks notebook format) — creates schemas, all 9 metadata/quarantine tables, generates + uploads data to the Volume, writes an audit_log row.
- **Live verification performed** (not just code review):
  - `mourya_s.banking` and `mourya_s.schema_guard` schemas created via `databricks schemas create`.
  - All 9 DDL statements (schema_registry, schema_history, column_metadata, dependency_map, impact_reports, anomaly_scores, dq_results, audit_log, quarantine) executed against the live SQL warehouse (`a4d3a0c272008341`) via the SQL Statement Execution API — all `SUCCEEDED`, confirmed present via `SHOW TABLES`.
  - `mourya_s.banking.source_files` Volume created; all 5 synthetic data files uploaded and listed successfully.
  - Whole project synced to workspace path `/Users/mourya.s@diggibyte.com/schema_guard` via `databricks sync`.

### Gotcha for future CLI calls (Git Bash / Windows)

`databricks api post /api/2.0/...` gets its path mangled by Git Bash's POSIX-path auto-conversion (e.g. `/api/2.0/sql/statements` becomes `C:/Program Files/Git/api/2.0/sql/statements`, giving a false 404). Fix: prefix the command with `MSYS_NO_PATHCONV=1`, e.g.:
```
MSYS_NO_PATHCONV=1 databricks api post /api/2.0/sql/statements --profile diggibyte --json '...'
```
Same applies to `databricks fs cp` — use `/Volumes/...` paths directly (not `dbfs:/Volumes/...`); the `dbfs:` scheme hits a restricted legacy API for this account.

## Blockers / open questions

- None currently blocking.

## Next action

Start WP2: medallion happy path — `src/pipelines/bronze_ingest.py`, `silver_transform.py`, `gold_publish.py`, DQ gates, quarantine, reconciliation invariant, idempotent batch_id. Verify by running twice and confirming no duplicate rows.

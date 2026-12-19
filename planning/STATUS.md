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
| WP2 | Medallion happy path (bronze/silver/gold, DQ gates, idempotency) | DONE | See below |
| WP3 | Fingerprint + change detector + metadata store | DONE | See below |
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

### WP2 detail — verified live, retry-safety proven by actually re-running

- Built `src/pipelines/bronze_ingest.py` (idempotent `_batch_id = sha256(file+size+day)`, append-only Bronze with mergeSchema), `dq_gates.py` (pure check functions: completeness, uniqueness, validity, reconciliation — persisted to `dq_results` regardless of pass/fail), `silver_transform.py` (dedup + validity + quarantine, never silently dropping rows), `gold_publish.py` (customer_360, daily_txn_summary, risk_exposure; gated on the reconciliation invariant via `QualityGateError`).
- Built `notebooks/02_pipeline_happy_path.py` orchestrator: Bronze → Silver → Gold with per-step audit_log rows.
- **Live verification performed** by submitting real Jobs API runs against the workspace (not just code review):
  - Ran via `databricks jobs submit` (one-time run, no persistent Job object, matching the earlier "no Job required" decision) against notebook paths under `/Users/mourya.s@diggibyte.com/schema_guard/notebooks/`.
  - Final clean run: `bronze_accounts=503 → silver_accounts=495 + quarantine=8` (3 dup + 5 validity); `bronze_transactions=5000 → silver_transactions=4980 + quarantine=20` (invalid currency); `bronze_partners=200 → silver_partners=200`. All three `check_reconciliation` results `passed=true`.
  - Gold tables populated: `gold_customer_360=495`, `gold_daily_txn_summary=1513`, `gold_risk_exposure=495`.
  - **Retry safety proven**: re-ran the full happy path a second time: Bronze/Silver/Gold row counts were identical to the first run (idempotent batch_id skip + overwrite-mode recompute both worked). This directly satisfies the reviewer checklist item "re-run → no duplicates, row counts identical."
  - `mourya_s.banking.quarantine` is intentionally pure append-only (plan Section 3.1) — re-running the pipeline without truncating it will double-append the same rejected rows. Truncated it twice during debugging to get a clean single-run state for the demo. **Known limitation, accepted on purpose**: do not casually re-run the happy path between the final rehearsal and the live demo without truncating `quarantine` (and `dq_results`/`audit_log` if a clean dashboard view matters) first.

### Bugs found and fixed during WP2 (real, caught by actually running it — not caught by reading the code)

1. **RDD call on serverless**: `df.rdd.isEmpty()` in the quarantine helper raised `RDD_NOT_SUPPORTED` on serverless compute. Fixed to `df.limit(1).count() == 0`.
2. **Strict date parsing**: `F.to_date()` raised `CANNOT_PARSE_TIMESTAMP` on the deliberately malformed `2026-13-45` test date instead of returning NULL. Fixed to `try_to_date(...)` via `F.expr`.
3. **Silent loss via dedup** (real violation of the plan's own "no silent loss" rule, Section 0.4 rule 1): duplicate rows dropped by the `row_number()==1` window filter were never counted in Silver or quarantine, breaking the reconciliation invariant (`503 != 495 + 5`). Fixed by quarantining the `_rn > 1` duplicate rows explicitly in all three Silver transforms (accounts, transactions, partners) with `check_name='uniqueness'`.
4. **Notebook path resolution**: `os.getcwd()` inside a Databricks notebook job does not reflect the workspace file tree the way a local script would assume. Fixed both notebooks to derive the project root from `dbutils.notebook.entry_point...notebookPath()` instead.
5. **`dbutils.fs.cp("file:...", ...)`** is blocked for this account (`INSUFFICIENT_PERMISSIONS` on the `file:` scheme) — same restriction as the CLI's `dbfs:` scheme issue from WP1. Fixed by having `generate_data.py` write directly to the Volume path (`--out-dir /Volumes/...`) instead of generating locally then copying.

### WP3 detail — verified live by scanning the real Bronze/Silver/Gold tables twice

- Built `src/schema_guard/fingerprint.py` (pure, no Spark import at module load — SHA-256 over canonical schema JSON, column-order-insensitive, audit-columns excluded, recursive struct/array/map normalization).
- Built `src/schema_guard/detector.py` (pure `diff_schemas`: TYPE_CHANGE, ADDED, DROPPED, PROBABLE_RENAME via `difflib.SequenceMatcher`, REORDERED).
- Built `src/schema_guard/metadata_store.py` (idempotent MERGE into `schema_registry`/`schema_history`/`column_metadata`) and `src/schema_guard/scan.py` (orchestration: fingerprint → fast-path hash check → diff → persist).
- **16 unit tests, all passing**, covering exactly the fault scenarios the plan names (`tests/test_fingerprint.py`, `tests/test_detector.py`): reorder-insensitivity, nested-type changes, audit-column exclusion, `txn_id`→`transaction_id` rename, `fee`→`fee_amount` rename (matching `data/generate_data.py`'s v1→v2 partner schema), decimal precision TYPE_CHANGE, ADDED/DROPPED without false rename matches.
- **Real bug found in the plan itself, not just the code**: the plan specified a rename-similarity threshold of `> 0.8`, but its own two named test scenarios score 0.50 (`txn_id`/`transaction_id`) and 0.46 (`fee`/`fee_amount`) with `difflib.SequenceMatcher` — neither would ever be flagged as a rename at that threshold. Recalibrated to `0.45` (still well clear of unrelated pairs like `account_id`/`risk_tier` at 0.21); `planning/plan (2).md` Section 4.2 updated to document this.
- **Live verification performed** by submitting `notebooks/03_schema_guard_scan_test.py` (a WP3-only verification harness, not the final demo notebook) twice via Jobs API against all 9 real Bronze/Silver/Gold tables:
  - First run: all 9 tables correctly recorded as `NEW`, `schema_version=1`, `change_type=INITIAL` in `schema_registry`/`schema_history`.
  - Second run (no schema change in between): `schema_registry.status` flipped `NEW→OK` for all 9 tables, but `schema_history` stayed at exactly 9 rows — the fast hash-equality path correctly skipped writing a redundant history row. This proves the `NO_CHANGE` short-circuit works against real Unity Catalog schemas, not just the pure unit tests.
  - `column_metadata` spot-checked for `silver_accounts`: all 11 columns present with correct ordinals, types, and audit columns included (for reference) even though excluded from the hash.

## Blockers / open questions

- None currently blocking. Quarantine/dq_results/audit_log accumulate across re-runs by design (see WP2 known limitation above) — remember to truncate before the final demo rehearsal if the pipeline gets re-run again before then.
- SQL warehouse auto-stops after 5 min idle; a query right after an idle period returns `PENDING` while it restarts — retry after a short wait rather than treating it as a failure.

## Next action

Start WP4: Lineage (system.access.table_lineage primary, static config fallback) + impact analysis (BFS blast radius + severity scoring). Verify: dependency_map populated from real system lineage after the happy-path pipeline has run; blast radius matches asserted hops against the static config graph in `config/tables.yaml`.

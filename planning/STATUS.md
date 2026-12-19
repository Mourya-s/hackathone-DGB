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
| WP4 | Lineage (system tables) + impact/blast radius | DONE | See below |
| WP5 | Risk scoring + narrator (template + pluggable AI) + orchestrator | DONE | See below |
| WP6 | Fault injection + demo notebook + published dashboard + alert + AutoFix | DONE | See below |
| WP7 | Evidence, docs, rehearsal | DONE | See below |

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

### WP4 detail — two distinct lineage entry points, verified live and via unit tests

**Confirmed fact about this workspace**: the hackathon account does not have `USE SCHEMA` on `system.access` (`PERMISSION_DENIED`, confirmed directly — could not even `DESCRIBE TABLE system.access.table_lineage`). This is exactly the risk the plan's own risk register pre-decided a mitigation for (Section 12: "No `system.access` permissions in workspace → Static-config lineage (WP4 fallback) — rehearse both modes"). The fallback is what actually runs live in this workspace today; the system-lineage code path is real, correct, and will activate automatically in a workspace that does grant that permission — it is not stubbed out or faked.

Per [[conversation guidance]] (user asked for a genuinely plug-and-play module, not one hardcoded to our banking tables), WP4 ended up with **two deliberately separate entry points** in `src/schema_guard/lineage.py`:

1. **`discover_edges(spark, table_filter_prefix, static_config_path)`** — for *our own* pre-mapped banking demo tables only. Tries `system.access.table_lineage` first; only falls back to `config/tables.yaml`'s hand-written `static_dependency_map` if system lineage returns nothing. This is the path the demo actually uses.
2. **`discover_lineage_for_job(spark, job_id)`** (in `lineage.py`, built on `discover_edges_for_job`/`discover_job_tables` in `lineage_sources/system_lineage.py`) — the general-purpose, plug-and-play entry point: give it any Databricks job_id, get back every table that job's runs have touched and the edges between them, with **zero manually-maintained table lists**. If system lineage is unavailable for that job, it returns an explicit `mode='NO_LINEAGE_AVAILABLE'` result rather than silently guessing from a config file that was never written for an arbitrary job — a static YAML fallback only makes sense for tables someone has actually pre-mapped, which an arbitrary job's tables are not.

Every `Edge` always carries `detection_mode` (`SYSTEM_LINEAGE` vs `STATIC_CONFIG`) end to end, through persistence into `dependency_map` and into `audit_log` (`mode_used=...`), so automatically-discovered dependencies are always visibly distinguishable from fallback ones — never hidden in a column nobody looks at.

- Built `src/schema_guard/lineage_sources/system_lineage.py` (primary source + job-scoped discovery), `static_config.py` (fallback, scoped to pre-mapped tables only), `lineage.py` (orchestrator + idempotent MERGE persist), `impact.py` (pure BFS blast radius + severity + impact score, exact weights from plan Section 4.4).
- **Real bug found and fixed by actually running it**: `persist_edges`'s `spark.createDataFrame(rows)` from `Row` objects raised `CANNOT_DETERMINE_TYPE` when `via_job_id`/`via_task` were all-`None` across a batch (true for every `STATIC_CONFIG` edge) — Spark's type inference needs at least one non-null value per column. Fixed with an explicit `StructType` schema instead of relying on inference.
- **29 unit tests passing**, including 8 for `impact.py` (BFS hop counts against the actual `config/tables.yaml` graph, severity thresholds, the exact impact-score formula) and 5 for the job-scoped discovery path (mocked `spark.sql`, no cluster needed) proving the no-silent-fallback behavior.
- **Plan correction**: Section 4.4's verify step illustrated a chained 3-hop example (`gold_daily_txn_summary: 1, gold_risk_exposure: 2, gold_customer_360: 3`) that doesn't match our actual static graph (all three Gold tables are direct 1-hop children of the relevant Silver tables, no Gold→Gold edges). Updated the plan text and asserted the real hop structure instead, plus a genuine multi-hop case from `bronze_transactions` (1 hop to Silver, 2 hops to all three Gold tables).
- **Live verification performed**: ran `notebooks/04_lineage_impact_test.py` via Jobs API. Confirmed `dependency_map` has all 9 edges with `detection_mode=STATIC_CONFIG, confidence=0.99` (system lineage correctly returned empty first, exactly as expected given the permission gap), and `audit_log` records `mode_used=STATIC_CONFIG, edge_count=9` — the mode distinction is visible in the data, not just in code. Cross-checked the persisted edges against `impact.py`'s pure functions locally: blast radius from `silver_transactions` gives all three Gold tables at 1 hop/HIGH severity, `impact_score=0.65` for a simulated TYPE_CHANGE — matches the unit tests exactly.

### WP5 detail — guard.py orchestrator, verified live with a real injected fault

Built per [[conversation guidance]]: lightweight, reuses every existing module (no duplicate logic), simple statistical scoring + deterministic narrative by default, AI strictly optional, job_id tracked end to end, and lineage-unavailability reported explicitly rather than hidden.

- `src/schema_guard/anomaly.py`: `AnomalyFeatures` + `compute_features()` (from a `ColumnChange` list), `zscore_anomaly_score()` (plan Section 5.1 — mean(|z|)/3 capped at 1.0; returns a neutral 0.5 with <2 history points, since that's genuinely "no baseline yet," not "safe"), `risk_score()` and `priority()` (exact formulas/thresholds from Section 5.2). Isolation Forest was not built — out of scope per this WP's instruction to keep things lightweight and statistical, and the plan itself demotes it to stretch-tier.
- `src/schema_guard/narrator.py`: `ModelConfig` (provider/endpoint/token/model_name — nothing hardcoded), `IncidentCard`, `render_template()` (every sentence cites a concrete field; missing evidence renders as literal `EVIDENCE NOT FOUND`; explicitly states when lineage is `NO_LINEAGE_AVAILABLE` rather than silently reporting zero downstream impact), `narrate()` (default `model_config=None` → template only, no network call; AI polish via `databricks_ai_query` or `openai_compatible` always falls back to the template on any failure/timeout).
- `src/schema_guard/guard.py`: the orchestrator. `run(spark, table_name, job_id=None, static_config_path=None, layer=..., sla_breached=..., model_config=None)` ties scan → lineage (job-scoped first if `job_id` given, static-config fallback second) → impact → anomaly/risk → narrate → persist into one call. `job_id` flows through to the `IncidentCard`, the narrative text, and `audit_log`.
- **Real bugs found and fixed by actually running it** (same pattern as every prior WP):
  1. `scan_table`'s `INITIAL` status (first time a table is ever seen) was falling through to full incident creation with empty `change_detail` — a report about nothing. Fixed: `guard.run()` now treats `INITIAL` the same as `NO_CHANGE` (returns `None`, nothing to report; onboarding a table isn't an incident).
  2. **Self-referential anomaly baseline**: `scan_table()` writes the current run's `schema_history` row *before* `guard.run()` builds the z-score baseline from history, so the current change was being counted as part of its own "normal" baseline — understating the anomaly score for exactly the event being scored (observed: `0.08` instead of the correct neutral `0.5` with only one real prior data point). Fixed by excluding the current `run_id` from `_history_features`'s query.
- **42 unit tests passing** (5 new for anomaly, 8 new for narrator — including template-default-is-first-class, AI-failure-falls-back-to-template, and literal `EVIDENCE NOT FOUND` on missing evidence).
- **Live verification performed**: registered a clean baseline for `silver_accounts` (via `03_schema_guard_scan_test`), then ran `notebooks/05_guard_run_test.py` which injects a real `ALTER TABLE ADD COLUMN risk_flag`, calls `guard.run()` with no `job_id` and no `model_config`, and reverts the column afterward. Confirmed in `mourya_s.schema_guard.impact_reports`: `change_type=ADDED`, lineage correctly falls back to `STATIC_CONFIG` with both downstream Gold tables at 1 hop/HIGH severity, `impact_score=0.38`, `anomaly_score=0.5` (correct neutral value), `risk_score=0.41` (`0.6*0.5 + 0.3*0.38 + 0.1*0 = 0.41`, exact formula match), `priority=P2`, narrative fully grounded and cites every field, `narration_source=template` (no AI connected, as expected). Table confirmed reverted to its original schema afterward (`DESCRIBE TABLE` shows no `risk_flag`).

### WP6 detail — full banking demo, published dashboard + alert, human-in-the-loop AutoFix

Built per the hackathon conversation's priorities: one complete demo (detect → impact → suggest fix → approve → safely apply → validate), the DQ pipeline kept strictly separate/untouched, every module reused rather than duplicated, everything verified against the live workspace, STATUS.md updated. No Genie credits used — not needed, work was sequential/tightly coupled enough to do directly.

**New modules:**
- `src/jobs/inject_fault.py` — reversible `txn_id`↔`transaction_id` rename on the live Volume source CSVs (`inject`/`revert`, both idempotent — re-running either is a safe no-op) plus a local-file variant (`inject_local`/`revert_local`) used for fast iteration without touching the cluster.
- `src/schema_guard/autofix.py` — human-in-the-loop AutoFix, deliberately narrow scope:
  - Only triggers conceptually on a `PROBABLE_RENAME` (the one change type with an obvious one-line code fix).
  - `find_candidate_files()` scans **only** `.py` files under `src/pipelines/` — never `schema_guard/` or anywhere else, so a column name appearing in a test fixture or docstring is never touched.
  - `build_fix_preview()` rewrites **only quoted string-literal occurrences** (`"txn_id"`, `'txn_id'`) of the old column name — a bare Python identifier use is deliberately left alone, since that's a different, riskier kind of edit this tool does not attempt.
  - `apply_fix_to_branch()` **refuses to run on a dirty working tree** and always creates a brand-new git branch, applies the edit there, commits, and returns to the original branch — the current checkout is never touched. Verified by a unit test that byte-compares the working tree file before/after.
  - `validate_fix()` runs the full pytest suite against the branch via a `git worktree` (never disturbing the current working tree), then removes the worktree.
  - **No automatic merge, ever.** The branch is left for a human to review and merge themselves.
- `src/schema_guard/approval.py` — a Databricks notebook widget gate defaulting to `REJECT`; a human must explicitly set it to `APPROVE`. Every decision (either way) is written to `audit_log`.
- `src/jobs/run_autofix_apply.py` — runs **locally** (not inside Databricks — see note below), reads the most recent `AUTOFIX_DECISION` for a given incident_id from the live `audit_log`, and refuses to apply anything unless that decision was `APPROVED`. This is what actually calls `apply_fix_to_branch`/`validate_fix`.

**Why the apply step runs locally, not inside the notebook:** the synced Databricks Workspace folder (`/Users/.../schema_guard`) is a plain directory, not a git-backed Databricks Repo (confirmed via `databricks workspace get-status` — `object_type: DIRECTORY`), so there is no git history to branch from inside Databricks. The demo notebook does detect → analyze → preview → capture the human's decision (writes to `audit_log`); the actual git-branch-and-validate step runs here, against the real repo, the same way a human would review a generated diff before it becomes a PR — this was an explicit, asked-for design choice, not a workaround.

- `notebooks/06_schema_guard_demo.py` — the single complete demo: inject → run the DQ pipeline (untouched, just observed) → `guard.run()` detects and scores the incident → preview the fix → approval widget → (local apply, see above) → revert → full audit trail query at the end.
- `notebooks/07_dashboard_queries.sql` — the 6 panel queries from the plan plus a freshness-alert source query, each verified to return non-empty rows against live data **before** being wired into the actual dashboard (per the plan's own guidance).

**Published, real artifacts (not just queries) in the live workspace:**
- A **Databricks Lakeview dashboard**, "Schema Guard Overview" (`dashboard_id=01f1fb80fe6c192db938a7d7c3a17936`), created via `databricks lakeview create` + `databricks lakeview publish`, with 7 datasets and 7 widgets (table/bar) across all 6 plan panels, at `/Users/mourya.s@diggibyte.com/Schema Guard Overview.lvdash.json`.
- A **live, unpaused SQL Alert** ("Schema Guard - Freshness SLA Breach", `id=3902531701029214`) via `databricks alerts-v2 create-alert`, evaluating every 15 minutes, firing when any Bronze table's `_ingestion_ts` is older than its `freshness_sla_minutes` from `config/tables.yaml`.

**Real bugs found and fixed by actually running the full demo (not caught by code review):**
1. `guard.run()` returning `None` (when no change is detected against the current baseline) crashed every subsequent notebook cell, which assumed a result unconditionally. Fixed with an explicit `dbutils.notebook.exit(...)` early-stop and a clear message about why.
2. **Bronze accumulation across repeated test cycles**: Bronze is intentionally append-only with `mergeSchema=true` (correct design — Bronze should never lose raw history). But repeatedly injecting/reverting the same fault across multiple rapid test runs, *without* resetting the table between cycles, caused `bronze_transactions` to accumulate **both** `txn_id` and `transaction_id` columns simultaneously (confirmed by inspecting `_batch_id` values — the same source file had been ingested twice, once under each column name). This silently broke later `guard.run()` scans (seeing `NO_CHANGE` against an already-contaminated schema) and even broke the DQ pipeline itself (`UNRESOLVED_COLUMN` on `txn_id`, since by then the live Volume file had reverted but Bronze's schema hadn't). Root-caused by querying `_batch_id`/`_source_file` directly rather than guessing from the CLI's `databricks fs cat` output, which also turned out to be unreliable for catching the live state mid-flight. **Resolved** by: (a) a full `DROP TABLE`/`TRUNCATE` reset of every table and metadata table, and (b) switching from `databricks jobs submit --no-wait` + manual polling to synchronous (blocking) `databricks jobs submit` calls for the rehearsal sequence, so overlapping test runs can no longer race each other.
3. (Minor, same class) `databricks fs cat`/`databricks fs ls` against a Volume can lag behind the table's actual current content during rapid iteration — when in doubt, verify via a live SQL query (`read_files(...)` or `DESCRIBE TABLE`) instead of the CLI file-read commands.

**Live verification performed, both branches of the approval gate exercised:**
- **REJECT path** (`databricks jobs submit` with default widget value): fault injected, `bronze_transactions` scanned, a real incident created (`impact_score=0.42`, `risk_score=0.43`, `priority=P2`), `AUTOFIX_DECISION=REJECTED` recorded in `audit_log`. Confirmed no git branch was created and the Volume file was correctly reverted by the notebook's own cleanup step.
- **APPROVE path** (`databricks jobs submit` with `base_parameters: {"autofix_decision": "APPROVE"}` — confirmed this genuinely overrides the notebook widget's default): same incident flow, `AUTOFIX_DECISION=APPROVED` recorded. Then ran `src/jobs/run_autofix_apply.py --incident-id <id>` **locally**: it read the `APPROVED` decision from the live `audit_log`, created branch `autofix/SG-20261219-6259a501-txn_id-rename`, committed a 3-line diff (exactly the 3 genuine `"txn_id"` string-literal column references in `silver_transform.py` — correctly leaving the unrelated `"duplicate txn_id"` log-message string untouched), ran the full 50-test suite against that branch (all passed), and recorded `AUTOFIX_APPLIED, outcome=SUCCESS` back to `audit_log`. Confirmed `master` was byte-identical before and after (`git diff master` on `silver_transform.py` shows no changes) and the branch was never merged.
- Also tested the refusal path directly: running `run_autofix_apply.py` against the earlier `REJECTED` incident correctly printed "No APPROVED decision found... refusing to apply anything" and did not touch git at all.

**Post-publish fix (found by the user actually opening the dashboard):** every widget initially failed to render with `This widget reads from "main_query", but its available queries are: "q1"` (etc., one per widget). Root cause: Lakeview widgets expect their query to be named the literal reserved string `"main_query"` — naming them `q1`..`q7` (to keep them readable while authoring the spec) breaks the renderer's lookup, even though the dashboard still saved/published without any API-level error. Fixed by renaming every widget's `queries[].name` to `"main_query"`, then `databricks lakeview update` + `databricks lakeview publish` again. Confirmed via `lakeview get` that all 7 widgets now read `main_query`. **Lesson**: a successful `lakeview create`/`publish` API call does not guarantee the widgets will actually render — always open the dashboard in a browser (or ask the user to) before calling it done.

**No Databricks Pipeline (DLT) was created anywhere in this project** — "pipeline" in our code/docs refers only to the plain PySpark modules in `src/pipelines/` (bronze_ingest.py, silver_transform.py, gold_publish.py), run via Jobs API notebook tasks, exactly as the plan specifies. There is no Delta Live Tables pipeline object in this workspace for DE-068.

**Second post-publish fix (dashboard was all tables, one widget showed "Invalid widget definition is imported"):** the `main_query` fix made widgets render, but (1) the `bar` widget for quarantine volume used `x`/`y`/`color` encodings without a `scale.type` on each axis, which Lakeview rejected as invalid, and (2) every panel had been built as a `table` widget, which is correct for detail views but gives no visual read of the demo at a glance. Rebuilt the dashboard (`notebooks/schema_guard_dashboard.lvdash.json`, now the current reference) with: 4 `counter` KPI tiles (tables tracked, open incidents, total quarantined rows, DQ check failures — 3 new lightweight aggregate datasets added for these), a `pie` chart for incidents by priority, and 3 `bar` charts (DQ pass/fail by check, quarantine volume by table, anomaly scores by table) — each axis now carries an explicit `scale: {"type": "categorical"|"quantitative"}`, which is what the earlier spec was missing. The 4 detail panels (pipeline health, schema timeline, blast radius, incident feed) remain `table` widgets, which is the right choice for row-level detail. Updated + re-published; confirmed via `lakeview get` that all 12 widgets (4 counter + 1 pie + 3 bar + 4 table) are present with the corrected encodings.

## Blockers / open questions

- None currently blocking. All tables/metadata reset to a clean state after WP6 testing (one real incident + its AutoFix branch kept as evidence — see below).
- SQL warehouse auto-stops after 5 min idle; a query right after an idle period returns `PENDING` while it restarts — retry after a short wait rather than treating it as a failure.
- Confirmed (not just suspected): this workspace account lacks `USE SCHEMA` on `system.access` — the demo's lineage will visibly run in `STATIC_CONFIG` mode. This is a known, pre-mitigated risk per the plan, not a new problem.
- **Important for any future rehearsal**: always run the setup → happy-path → demo sequence with *synchronous* (blocking) `databricks jobs submit` calls, one at a time, never `--no-wait` with manual polling for anything that touches Bronze. Verify Volume file state via a SQL query, not `databricks fs cat`, which can lag.
- The git branch `autofix/SG-20261219-6259a501-txn_id-rename` is intentionally still present in the local repo as real evidence of the human-in-the-loop AutoFix flow — not merged, not deleted. Delete it manually once no longer needed for the submission (`git branch -D autofix/SG-20261219-6259a501-txn_id-rename`).
- The published dashboard and alert are real, live, billable workspace objects (dashboard_id `01f1fb80fe6c192db938a7d7c3a17936`, alert id `3902531701029214`) — they will keep evaluating/consuming warehouse time until deleted or the workspace access window ends at 3:30 PM IST.

### WP7 detail — documentation, test evidence, final export

- Rewrote `README.md` from scratch: architecture diagram, project layout, quick-start commands, design decisions table, pluggable AI usage example, live workspace artifacts list, hackathon submission details.
- Created `docs/demo_script.md`: step-by-step 5–7 minute demo script with talk tracks, pre-demo checklist, CLI commands, key numbers to cite, fallback mode explanation, and Q&A prep table.
- Created `docs/test_evidence.md`: comprehensive evidence document with unit test suite (58 tests, all passing), live table row counts (all 10 tables verified via SQL Statement API), idempotency proof, change detection walkthrough, impact/risk/priority calculations with exact formulas, AutoFix both-paths evidence, dashboard/alert details, all 12 bugs found/fixed, and known limitations.
- Full test suite confirmed: 50 + 8 = 58 tests, all passing.
- Live table counts re-verified: all 10 tables match expected values.

## Next action

Push to GitHub and sync to Databricks workspace for final submission before 3:30 PM IST.

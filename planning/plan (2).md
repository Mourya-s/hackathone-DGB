# DE-068: Data Lineage & Change Impact — Banking Edition
## Metadata-Driven Schema Change Detection & Impact Analysis Framework
### Diggibyte AI Day Hackathon — Three-Hour Sprint Plan (v2.0)

> **v2.0 changelog (inputs added for the code-generating LLM):**
> 1. New **Section 0 — Build Contract**: hard constraints, naming, environment, and must/should/stretch tiering. The codegen LLM must read this first.
> 2. **Lineage primary mode switched**: Unity Catalog system tables (`system.access.table_lineage`, `system.access.column_lineage`) are now the PRIMARY lineage source (zero parsing, already maintained by Databricks). Jobs API code-parsing is demoted to enrichment/fallback; static YAML stays last-resort.
> 3. **Exact DDL** for all `schema_guard` metadata tables added (Section 3) — generate them verbatim.
> 4. **Function/dataclass contracts** added per module so the codegen LLM has unambiguous interfaces (Section 4).
> 5. Fingerprint canonicalization spec tightened (nested types, audit-column exclusion, ordinal handling).
> 6. Narrator made **deterministic-template-first**, LLM-polish optional — the demo never breaks if the LLM endpoint is down.
> 7. Anomaly scoring: statistical z-score baseline is primary, Isolation Forest is stretch (tiny data).
> 8. Ops UI: DBSQL dashboard is primary; Streamlit via a Databricks App is stretch; notebook-UI is the guaranteed fallback.
> 9. **Work packages with per-package prompts** added (Section 9) — feed each package to the codegen LLM one at a time, in order.
> 10. Risk register with pre-decided mitigations added (Section 12).

---

## 0. Build Contract (READ FIRST — for the code-generating LLM)

### 0.1 Hard constraints

- **Compute:** Databricks serverless compute, PySpark + Python 3.11+. `SparkSession` already exists as `spark` — never create one.
- **Catalog/schema layout (use these exact names everywhere):**
  - Catalog: `mourya_s` (create with `CREATE CATALOG IF NOT EXISTS mourya_s` if permitted; otherwise use the workspace default catalog and keep the same schema names).
  - Business schema: `mourya_s.banking` — bronze_, silver_, gold_ tables.
  - Metadata schema: `mourya_s.schema_guard` — all framework tables.
- **All framework metadata writes** are idempotent `MERGE`s keyed on natural keys (given in DDL). Never `append` to a metadata table twice in one run.
- **All library installs** pinned: `pip install databricks-sdk scikit-learn pyyaml python-Levenshtein` (only if missing; serverless has most preinstalled — check before installing).
- **Time discipline:** each work package (Section 9) must produce a *runnable, verified* artifact before the next package starts. No package may depend on a stretch-tier component.

### 0.2 Tiering (build order within every package)

| Tier | Meaning |
|------|---------|
| **MUST** | Demo fails without it. Build and verify first. |
| **SHOULD** | Improves the score, cheap once MUST exists. Build second. |
| **STRETCH** | Only if ≥20 min spare. Demo must not depend on it. |

### 0.3 Component tier map

| Component | Tier |
|-----------|------|
| Synthetic data gen + Bronze/Silver/Gold happy path | MUST |
| Fingerprint + change detection + metadata store | MUST |
| Lineage (system tables) + BFS impact + severity score | MUST |
| Deterministic incident narrator (template, grounded) | MUST |
| Fault injection + end-to-end demo notebook | MUST |
| DBSQL dashboard (4+ panels on metadata tables) | MUST |
| DQ gates + quarantine accounting | SHOULD |
| Risk score (z-score anomaly) + prioritization | SHOULD |
| LLM polish for narrator (pluggable `ModelConfig`, user-supplied, no default) | SHOULD |
| Streamlit app via Databricks App | STRETCH |
| Isolation Forest | STRETCH |
| Jobs API code-parser lineage | STRETCH |
| Column-level lineage from `system.access.column_lineage` | STRETCH |

### 0.4 Non-negotiable rules

1. **No silent loss:** the invariant `bronze_rows == silver_rows + quarantine_rows` is asserted after every silver run and persisted in `audit_log`.
2. **No auto-mutation:** the framework never ALTERs or writes a business table. Every proposed action is a dry-run diff requiring human approval.
3. **Grounded narration:** every sentence in an incident narrative cites a metadata row (table, column, version, score). If evidence is missing, the sentence says `EVIDENCE NOT FOUND` — never invented.
4. **Honest limitations documented:** rename detection is a similarity heuristic; lineage edges from parsing are best-effort; both are labeled in output.

---

## 1. Executive Summary

**Problem:** Banking data pipelines lack visibility into upstream schema changes. When a source system silently adds a column, renames a field, or changes a data type, downstream Bronze → Silver → Gold transformations break or silently corrupt data. Engineers waste hours manually tracing which tables are affected.

**Solution:** A lightweight, metadata-driven Python framework ("Schema Guard") that:
1. Fingerprints schemas of registered Delta tables using SHA-256 hashing
2. Detects column-level changes (add, drop, rename, type change) via metadata comparison
3. Traces downstream lineage (from Unity Catalog system lineage tables — no code parsing needed) to compute blast radius
4. Scores operational risk using anomaly detection
5. Generates grounded incident explanations (deterministic template + optional LLM polish) with recommended actions
6. Publishes a BI dashboard for pipeline health visibility

**Theme Fit:** Directly addresses *"trace dependencies and assess the impact of upstream changes"* with *"clear Bronze, Silver and Gold responsibilities, incremental processing and explicit data-quality rules."*

---

## 2. Architecture Overview

```
+------------------------------------------------------------------+
|                        SOURCE LAYER (Synthetic)                   |
|  +--------------+  +--------------+  +----------------------+  |
|  | accounts.csv |  | transactions |  |  partners_feed.json  |  |
|  | (batch file) |  |  (Delta)     |  |  (schema evolves v1->v2) |
|  +------+-------+  +------+-------+  +----------+-----------+  |
+--------+----------------+---------------------+------------------+
         |                |                     |
         v                v                     v
+------------------------------------------------------------------+
|                     SCHEMA GUARD FRAMEWORK                         |
|  1. Schema Fingerprint Engine (SHA-256 over canonical schema JSON)|
|  2. Change Detection Engine (column-level diff)                   |
|  3. Lineage: system.access.table_lineage (primary)                |
|     + Jobs API parser (fallback) + tables.yaml (last resort)       |
|  4. Impact Analysis Engine (BFS blast radius + severity scoring)   |
|  5. Anomaly/Risk Scoring (z-score baseline; IF = stretch)         |
|  6. Incident Narrator (deterministic template + LLM polish)        |
+--------------------------------+---------------------------------+
                                 |
+---------------------------------v---------------------------------+
|  METADATA STORE (mourya_s.schema_guard Delta tables)                  |
|  schema_registry, schema_history, column_metadata,                |
|  dependency_map, impact_reports, anomaly_scores,                   |
|  dq_results, audit_log, quarantine                                 |
+--------------------------------+---------------------------------+
                                 |
+---------------------------------v---------------------------------+
|  Databricks SQL Dashboard (primary UI) + Streamlit App (stretch)  |
|  + SQL Alert on freshness SLA                                      |
+--------------------------------------------------------------------+
```

---

## 3. Medallion Architecture Design

| Layer | Tables | Responsibility |
|-------|--------|----------------|
| **Bronze** | `bronze_accounts`, `bronze_transactions`, `bronze_partners` | Raw ingestion, schema preserved as-is, `_ingestion_ts`, `_source_file`, `_batch_id` audit columns |
| **Silver** | `silver_accounts`, `silver_transactions`, `silver_partners` | Validated, deduplicated, typed, business keys enforced, DQ rules applied, quarantine for rejects |
| **Gold** | `gold_customer_360`, `gold_daily_txn_summary`, `gold_risk_exposure` | Curated, aggregated, BI-ready, SCD Type 2 where needed |

### 3.1 Framework Metadata Tables — EXACT DDL (generate verbatim)

All in schema `mourya_s.schema_guard`. Every table is Delta. Every write is a MERGE on the stated key.

```sql
CREATE SCHEMA IF NOT EXISTS mourya_s.schema_guard;

CREATE TABLE IF NOT EXISTS mourya_s.schema_guard.schema_registry (
  table_name        STRING,          -- fully qualified
  schema_version    INT,
  schema_hash       STRING,          -- SHA-256 hex
  last_checked_ts   TIMESTAMP,
  status            STRING           -- OK | CHANGED | NEW | ERROR
) USING DELTA;
-- MERGE key: table_name

CREATE TABLE IF NOT EXISTS mourya_s.schema_guard.schema_history (
  table_name        STRING,
  schema_version    INT,
  schema_hash       STRING,
  schema_json       STRING,          -- canonical serialized schema
  change_type       STRING,          -- INITIAL | ADD | DROP | RENAME | TYPE_CHANGE | REORDER | NO_CHANGE
  change_detail      STRING,          -- JSON array of per-column changes
  detected_ts       TIMESTAMP,
  run_id            STRING
) USING DELTA;
-- MERGE key: table_name + schema_version

CREATE TABLE IF NOT EXISTS mourya_s.schema_guard.column_metadata (
  table_name        STRING,
  schema_version    INT,
  column_name       STRING,
  data_type         STRING,
  ordinal           INT,
  nullable          BOOLEAN
) USING DELTA;
-- MERGE key: table_name + schema_version + column_name

CREATE TABLE IF NOT EXISTS mourya_s.schema_guard.dependency_map (
  source_table      STRING,
  target_table      STRING,
  via_job_id        BIGINT,
  via_task          STRING,
  detection_mode    STRING,          -- SYSTEM_LINEAGE | JOBS_API | STATIC_CONFIG
  confidence        DOUBLE,          -- 1.0 for system lineage, 0.6 for parsed, 0.99 for config
  first_seen_ts     TIMESTAMP,
  last_seen_ts      TIMESTAMP
) USING DELTA;
-- MERGE key: source_table + target_table + detection_mode

CREATE TABLE IF NOT EXISTS mourya_s.schema_guard.impact_reports (
  incident_id       STRING,          -- e.g. SG-20261219-001
  changed_table     STRING,
  change_detail     STRING,          -- JSON
  blast_radius      STRING,          -- JSON: {table: {hops, severity}}
  impact_score      DOUBLE,
  risk_score        DOUBLE,
  priority          STRING,          -- P1 | P2 | P3
  narrative         STRING,
  recommended_actions STRING,        -- JSON array
  created_ts        TIMESTAMP,
  status            STRING           -- OPEN | APPROVED | REJECTED | RESOLVED
) USING DELTA;
-- MERGE key: incident_id

CREATE TABLE IF NOT EXISTS mourya_s.schema_guard.anomaly_scores (
  table_name        STRING,
  run_id            STRING,
  feature_json      STRING,
  anomaly_score     DOUBLE,          -- 0-1
  method            STRING,          -- ZSCORE | ISOLATION_FOREST
  scored_ts         TIMESTAMP
) USING DELTA;
-- MERGE key: table_name + run_id

CREATE TABLE IF NOT EXISTS mourya_s.schema_guard.dq_results (
  run_id            STRING,
  table_name        STRING,
  check_name        STRING,          -- schema | completeness | uniqueness | freshness | reconciliation | validity
  passed            BOOLEAN,
  metric_value      DOUBLE,
  threshold         DOUBLE,
  failed_rows       BIGINT,
  checked_ts        TIMESTAMP
) USING DELTA;
-- MERGE key: run_id + table_name + check_name

CREATE TABLE IF NOT EXISTS mourya_s.schema_guard.audit_log (
  run_id            STRING,
  ts                TIMESTAMP,
  actor             STRING,          -- framework | human:<email>
  action            STRING,
  object            STRING,
  outcome           STRING,          -- SUCCESS | FAILURE | DRY_RUN | APPROVED | REJECTED
  detail            STRING
) USING DELTA;
-- Append-only by design (immutable log). run_id = uuid4 per guard.run().

CREATE TABLE IF NOT EXISTS mourya_s.banking.quarantine (
  source_table      STRING,
  batch_id          STRING,
  record            STRING,          -- JSON of the rejected row
  rejection_reason  STRING,
  check_name        STRING,
  quarantined_ts    TIMESTAMP
) USING DELTA;
-- Append-only; counted in the reconciliation invariant.
```

---

## 4. Component Breakdown (55% Engineering) — with contracts for the codegen LLM

Each module below specifies: **purpose → contract → implementation notes → verify step.** The codegen LLM should implement to the contract exactly, so modules compose without rework.

### 4.1 Schema Fingerprint Engine

**Contract:**

```python
def canonical_schema(schema: StructType) -> str:
    """Deterministic canonical JSON of a schema."""

def compute_schema_hash(schema: StructType) -> str:
    """SHA-256 hex of canonical_schema()."""

def schema_from_table(table_name: str) -> StructType:
    """spark.table(table_name).schema — full name mourya_s.banking.x"""
```

**Implementation notes (v2):**

- Use `schema.jsonValue()` to get a dict; recursively normalize it.
- **Canonicalization rules (exact):**
  1. Column list **sorted by column name** (so a pure column reorder does NOT fire a false change; record reorder separately via `ordinal` comparison in `column_metadata`).
  2. Each column contributes `(name, type_string, nullable)` only. Ignore comments.
  3. Nested/complex types: serialize the nested `fields` recursively with the same rules — do NOT stringify `dataType` opaquely, or `struct<a:int>` vs `struct<a bigint>` hash equal by accident.
  4. **Exclude audit columns** from the hash: `_ingestion_ts`, `_source_file`, `_batch_id`, `_version`. They are added by the pipeline, not by the source, and would double-fire changes. (This exclusion list lives in `config/tables.yaml`.)
  5. `json.dumps(..., sort_keys=True)` then `hashlib.sha256(canonical.encode()).hexdigest()`.

**Verify:** unit test — two schemas differing only in column order produce the same hash; schemas differing only in a nested field type produce different hashes.

### 4.2 Change Detection Engine

**Contract:**

```python
@dataclass
class ColumnChange:
    column_name: str
    change_type: str        # ADDED | DROPPED | TYPE_CHANGE | PROBABLE_RENAME | REORDERED
    old_value: str | None   # old type / old name for renames
    new_value: str | None
    confidence: float       # 1.0 for ADDED/DROPPED/TYPE_CHANGE; similarity for renames
    evidence: str          # human-readable diff line

def diff_schemas(old: StructType, new: StructType) -> list[ColumnChange]:
    """Column-level diff. Pure function — unit-testable without Spark."""
```

**Implementation notes:**

- **Fast path:** hash equality → `NO_CHANGE`, one row to `schema_history`, done.
- On mismatch: ADDED (in new not old), DROPPED (in old not new), TYPE_CHANGE (same name, different canonical type string).
- **Rename heuristic:** for each DROPPED column, find the best-matching ADDED column by `difflib.SequenceMatcher.ratio(name_old, name_new)` (preinstalled, no install needed); flag PROBABLE_RENAME if ratio > 0.45 AND type equality. Confidence = the ratio. Always labeled `probable` — human confirms. **v3 recalibration**: the plan's own named fault scenarios (`txn_id`→`transaction_id` = 0.50, `fee`→`fee_amount` = 0.46) never clear a 0.8 bar with `SequenceMatcher`, so the threshold is 0.45 instead — verified to still exclude unrelated pairs like `account_id`/`risk_tier` (0.21) and `account_id`/`balance` (0.24) in `tests/test_detector.py`.
- **REORDERED:** ordinal changed but name set identical — informational only, severity weight 0.

**Verify:** unit test with the fault-injection scenarios from Section 10 (`txn_id→transaction_id`, `fee→fee_amount`, `decimal(10,2)→decimal(12,2)`), asserting expected `ColumnChange` tuples.

### 4.3 Lineage & Dependency Graph

#### 4.3.1 Primary Mode — Unity Catalog System Lineage Tables (v2 change)

Databricks **already records table lineage** whenever a job/notebook runs. Read it directly — zero parsing, production-grade, and it makes the lineage a *measured fact* rather than a parsed guess:

```sql
SELECT source_table_full_name, target_table_full_name, entity_type, event_time
FROM system.access.table_lineage
WHERE (source_table_full_name LIKE 'mourya_s.banking.%' OR target_table_full_name LIKE 'mourya_s.banking.%')
  AND event_date >= current_date() - INTERVAL 7 DAYS
```

- Every bronze→silver→gold run writes these edges automatically. `SchemaGuard.run()` merely SELECTs them, maps to `Edge(source, target, detection_mode='SYSTEM_LINEAGE', confidence=1.0)`, and MERGEs into `dependency_map`.
- **Column-level (stretch):** `system.access.column_lineage` gives source→target column mappings — use it to upgrade impact analysis from table-level to column-level (e.g., "the rename of `txn_id` propagates to `gold_daily_txn_summary.txn_id` only, not the whole table").
- **Caveat the demo script should say:** system lineage requires the happy-path pipeline to have run at least once — run `02_pipeline_happy_path` BEFORE the demo notebook.

#### 4.3.2 Enrichment Mode — Databricks Jobs API parsing (stretch)

Kept from v1: `GET /api/2.1/jobs/runs/list`, `/api/2.1/jobs/runs/get`, parse notebook/SQL task source for table references, classify SOURCE vs TARGET, add edges with `detection_mode='JOBS_API', confidence=0.6`. Notebook source is fetched via Workspace export (`w.workspace.download(path)` with `databricks-sdk`). Only build this if system-table lineage is unavailable in the hackathon workspace or ≥20 min spare.

#### 4.3.3 Fallback Mode — Static config

`config/tables.yaml` with an explicit `dependency_map` (as in v1). `detection_mode='STATIC_CONFIG', confidence=0.99`. Both/modes write the same `dependency_map` table; the framework never cares how edges were discovered, only how confident it is.

**Contract:**

```python
@dataclass
class Edge:
    source: str; target: str
    via_job_id: int | None; via_task: str | None
    detection_mode: str; confidence: float

def discover_edges_system_lineage(lookback_days: int = 7) -> list[Edge]: ...
def discover_edges_static_config(path: str) -> list[Edge]: ...
def persist_edges(edges: list[Edge]) -> None: ...   # idempotent MERGE
```

**Fallback ordering inside `guard.run()`:** try system lineage → if `dependency_map` still empty for our tables, load static config → log which mode won in `audit_log`. Never silently drop an edge: unresolvable references get `confidence=0.0` and a warning row.

### 4.4 Impact Analysis Engine

**Contract:**

```python
def blast_radius(changed_table: str, edges: list[Edge]) -> dict[str, int]:
    """BFS: {downstream_table: hops}. 0 hops = unchanged table itself excluded."""

def severity(hops: int, change_types: list[str], layer: str) -> str:
    """HIGH | MEDIUM | LOW"""

def impact_score(change_types, blast: dict, layer: str, sla_breached: bool) -> float:
    """0-1, weighted as below."""
```

**Scoring spec (exact, so results are reproducible):**

```
change_type_weight = max over detected changes:  DROP=1.0, TYPE_CHANGE=0.8, RENAME=0.5, ADD=0.3, REORDER=0.0
downstream_count   = len(blast) normalized: min(1.0, len(blast)/5)
criticality        = gold=1.0, silver=0.7, bronze=0.4      (layer of the CHANGED table)
sla_breach         = 1.0 if freshness SLA already missed else 0.0
impact_score       = round(0.45*change_type_weight + 0.25*downstream_count
                         + 0.20*criticality    + 0.10*sla_breach, 2)
severity per downstream table: 1 hop + direct column hit -> HIGH;
  2 hops -> MEDIUM; >=3 hops -> LOW (cap the demo graph to 3 hops)
```

**Verify:** with the static config graph, a change on `silver_transactions` must yield correct hop counts per `config/tables.yaml`'s actual edges — assert in `tests/test_impact.py`. **v3 correction:** the plan originally illustrated this with a chained example (`gold_daily_txn_summary: 1, gold_risk_exposure: 2, gold_customer_360: 3`), but our actual `static_dependency_map` has all three Gold tables as *direct* children of the relevant Silver tables (no Gold→Gold edges), so a `silver_transactions` change yields all three Gold tables at 1 hop. The multi-hop case is still exercised and verified from `bronze_transactions` (1 hop to Silver, 2 hops to all three Gold tables).

### 4.5 Idempotent, Retry-Safe Ingestion

- **Bronze:** `INSERT OVERWRITE` partitioned by `_ingestion_date`; deterministic `_batch_id = sha256(source_file + file_size + ingestion_date)` — re-running the same file produces the same batch_id, so re-runs are provably no-ops. Demonstrate: run twice, assert row count unchanged (this is the demo's "retry safety" checkbox).
- **Silver:** MERGE on business key (`account_id`, `txn_id`/`transaction_id`, `partner_id`), `_version` column for optimistic concurrency.
- **Gold:** partition-level full recompute — idempotent by design.
- **MERGE schema-drift note (v2):** a plain MERGE fails if the source added columns. Use `.option("mergeSchema", "true")` on writes where intended, and let the DQ schema gate (4.6) decide whether the new column is allowed. The framework's job is to *flag and block the gate*, not to hide the drift — say this in the demo.
- **Framework runs:** MERGE into metadata tables on natural keys per DDL above.

### 4.6 Data Quality Gates

| Check | Rule | On Failure |
|-------|------|------------|
| Schema | Columns match registry contract | Quarantine + alert + BLOCK gold publish |
| Completeness | Null rate < threshold per critical column | Warn / quarantine |
| Uniqueness | No duplicate business keys | Deduplicate + log |
| Freshness | `max(_ingestion_ts)` within SLA | Alert (SQL Alert) |
| Reconciliation | bronze == silver + quarantine (row counts) | BLOCK gold publish |
| Validity | Domain rules (balance ≥ 0, IBAN format, ISO-4217 currency) | Quarantine |

**v2 note:** implement gates as one pure function per check: `check(df) -> CheckResult(name, passed, metric_value, threshold, failed_rows)`; persist to `dq_results`; block = raise `QualityGateError` caught by the orchestrator, which still commits DQ results + audit rows so the dashboard shows the red state. Blocking must be *visible*, never a silent crash.

---

## 5. Data Science Component (15%)

### 5.1 Anomaly Detection on Schema Evolution (v2: z-score first)

**Primary (MUST): statistical z-score baseline.** In 3 hours you will have <30 rows of history — Isolation Forest is statistically silly there and reviewers know it. Compute per-table-per-run features, then z-scores vs. history; `anomaly_score = min(1.0, mean of |z| / 3)`.

**Features per table per run:** `columns_count_delta`, `type_change_rate`, `rename_likelihood` (avg similarity of add/drop pairs), `schema_volatility_30d`, `ingestion_volume_zscore`, `null_rate_spike`.

**Stretch:** sklearn Isolation Forest with `contamination=0.1` once ≥20 history rows exist; report which `method` was used in `anomaly_scores.method` — honesty about method choice is itself a responsible-AI point.

### 5.2 Risk Prioritization

```
Operational Risk Score = 0.6 * anomaly_score + 0.3 * impact_score + 0.1 * sla_breach_flag
P1 > 0.7   P2 0.4–0.7   P3 < 0.4
```

### 5.3 Simple Evaluation
- Inject 3 known anomalies (schema change, duplicate batch, 5% malformed values) — each labeled with ground truth.
- Metric: score separation between injected-anomaly runs and normal runs (show the gap numerically: e.g., min anomalous score 0.81 vs. max normal 0.31) + precision/recall at the 0.7 P1 threshold. Persist per-fault results in `docs/test_evidence.md`.

---

## 6. AI Capability (Responsible AI)

### 6.1 Incident Narrator (v3: template-first, AI opt-in via pluggable connector)

**MUST — deterministic template narrator.** Build the full incident card from metadata rows only (exact format as v1 Section 6.1). It is 100% reproducible, needs no endpoint, and satisfies the grounding rule by construction. This is the **default mode**, not a degraded fallback — it runs standalone with no warning banner when no model is connected.

**SHOULD — pluggable AI polish, user-supplied credentials.** No model is hardcoded into the framework. A user who wants AI-assisted reasoning explicitly connects one by passing a `ModelConfig` at call time:

```python
@dataclass
class ModelConfig:
    provider: str          # "databricks_ai_query" | "openai_compatible" | "none"
    endpoint_url: str | None = None   # e.g. workspace serving endpoint, or external base_url
    token: str | None = None          # PAT / API key — never logged, never persisted to metadata tables
    model_name: str | None = None     # e.g. "system.ai.claude-sonnet-5-5", "gpt-4o", user's own deployment
    temperature: float = 0.0
    timeout_s: int = 20

def narrate(card: IncidentCard, model_config: ModelConfig | None = None) -> str:
    """model_config=None (default) -> pure deterministic template, no network call.
    model_config supplied -> template built first (grounded), then sent to the
    configured model with instruction 'rewrite only, do not add facts'.
    Any failure, timeout, or detected ungrounded claim -> return the template
    unchanged. The caller's credentials are used for that call only."""
```

- The framework ships with **zero default model and zero embedded credentials**. Workspace models (`system.ai.claude-sonnet-5-5`, `system.ai.gpt-6-3-astra`, etc.) are just one valid `provider="databricks_ai_query"` configuration a user can supply — not a built-in default — so the same connector works for a workspace model, an external OpenAI-compatible endpoint, or no model at all.
- `narrator.py` never assumes AI is available: every call site treats `model_config=None` as first-class, expected, normal operation.
- If a model is connected, the UI/notebook should show *which* model answered (provider + model_name) next to the narrative so the AI-assisted parts are distinguishable from the deterministic template — informational labeling, not a warning or threat-style message.

**Grounding rule (unchanged, enforce in code):** every claim cites a row from metadata tables — table name, version, score — no hallucinated evidence. Missing evidence → literal `EVIDENCE NOT FOUND`. This rule applies whether or not AI polish is used.

### 6.2 Safe Action Mode
- Framework **never auto-modifies** production tables.
- Proposed actions (e.g., "update column mapping config") require one-click approval (Streamlit stretch, or a notebook `input()`/widget prompt as fallback).
- All actions run dry-run first, showing before/after diff.
- Full audit trail in `audit_log` (actor, action, outcome=DRY_RUN/APPROVED/REJECTED).

---

## 7. BI Dashboard (15% — Databricks SQL Dashboard, primary UI)

**Panels (each = one dataset query over metadata tables):**
1. **Pipeline Health Overview** — status per table from `schema_registry` + last DQ pass + freshness SLA %
2. **Schema Change Timeline** — `schema_history` versions per table, colored by change_type
3. **Impact Blast Radius** — `impact_reports.blast_radius` rendered as an indented tree table (or table-level adjacency grid) — a real graph viz is stretch, don't burn time
4. **Data Quality Trends** — `dq_results` pass rates, quarantine volumes over time
5. **Anomaly & Risk Scores** — `anomaly_scores` heatmap/table + top-5 risky tables
6. **Incident Feed** — `impact_reports` cards: severity, status, priority

**v2 notes:** build the 6 dataset queries in `notebooks/04_dashboard_queries.sql` FIRST, run them, confirm non-empty — then wire widgets. Add one **Databricks SQL Alert** on freshness (`max(_ingestion_ts)` older than SLA) to cover the "alert/notify" box with near-zero effort.

---

## 8. Operational Interface (15%)

**Primary (guaranteed): notebook ops console** — `03_schema_guard_demo.ipynb` doubles as the ops interface: schema diff (two `display()`ed DataFrames side by side), blast-radius table, incident card, `guard.propose_action(dry_run=True)` diff, approve via widget.

**Stretch: Streamlit app via a Databricks App** (streamlit template) with the v1 page list — Overview, Schema Diff Viewer, Impact Explorer, Incident Detail, Quarantine Inspector, Run History. Only attempt if the dashboard + demo are done. Don't run Streamlit locally during the demo — that's a live-failure risk.

---

## 9. Three-Hour Execution Plan — work packages (feed these to the codegen LLM one at a time, in order)

Each package = one prompt to the codegen LLM + one verify step. Do not start the next until the verify passes.

| # | Time | Package (codegen prompt) | Verify |
|---|------|--------------------------|--------|
| WP1 | 0:00–0:20 | **Scaffolding + synthetic data**: `config/tables.yaml`, `data/generate_data.py` (accounts 500r, transactions 5000r, partners 200r, defects per §10, partners v1/v2 schema evolution), metadata DDL notebook `01_setup` | All 9 metadata tables exist; 3 sources on disk/volume; row counts match spec |
| WP2 | 0:20–0:50 | **Medallion happy path**: `pipelines/bronze_ingest.py`, `silver_transform.py`, `gold_publish.py` + DQ gates + quarantine + reconciliation invariant + idempotent batch_id | Run twice; second run changes nothing; reconciliation invariant holds |
| WP3 | 0:50–1:30 | **Fingerprint + detector + metadata store**: `fingerprint.py`, `detector.py`, `metadata_store.py`, unit tests | pytest green; reorder-insensitive hash test passes; fault scenarios diff correctly |
| WP4 | 1:30–1:55 | **Lineage + impact**: `lineage.py` (system-table SELECT + static config fallback), `impact.py`, BFS tests | `dependency_map` populated from real system lineage; blast radius matches asserted hops |
| WP5 | 1:55–2:15 | **Risk + narrator**: `anomaly.py` z-scores, `narrator.py` template (+ LLM polish w/ fallback), `guard.py` orchestrator + `run_schema_guard.py` | End-to-end `guard.run()` produces a populated `impact_reports` row with score 0.7–0.9 for injected fault |
| WP6 | 2:15–2:35 | **Demo + dashboard + alert**: `inject_fault.py`, `03_schema_guard_demo.ipynb`, `04_dashboard_queries.sql` → DBSQL dashboard, SQL alert | Fault injected → incident detected → blast radius → narrative → dry-run approval; all dashboard panels non-empty |
| WP7 | 2:35–3:00 | **Evidence + rehearsal**: README, `docs/demo_script.md` (§14), screenshots into `docs/test_evidence.md`, full 5-min rehearsal + one fallback rehearsal (static-config mode) | Rehearsal completes in <5 min without errors |

**Stretch slots (only after WP7):** Streamlit Databricks App; Isolation Forest; Jobs API parser; column-level lineage.

**Fault injection for demo:** `inject_fault.py` alters the transactions source (renames `txn_id`→`transaction_id`, adds `fee_amount`, `amount` decimal(10,2)→(12,2)), injects a duplicate batch and 5% malformed records. It MUST be reversible (`--revert` flag) so a rehearsal can reset state.

---

## 10. Synthetic Data Design (unchanged from v1)

**`accounts.csv`** (~500 rows) — `account_id, customer_name, account_type, balance, currency, open_date, status`; defects: 3 duplicate rows, 2 negative balances, 1 malformed date.

**`transactions`** (Delta, ~5,000 rows) — `txn_id, account_id, amount, currency, txn_type, timestamp, channel`; defects: late-arriving batch, 10 rows with invalid currency codes.

**`partners_feed.json`** (~200 records) — nested `{partner: {...}, facilities: [...]}`; v1 has `fee`, v2 has `fee_amount` + new `risk_tier` — the primary schema-evolution trigger, delivered as two files (batch 1, batch 2) written at setup time.

All generators take a fixed `random.seed(68)` for reproducibility; committed samples of each file go in `data/samples/` for reviewers.

---

## 11. File Structure (v2 additions marked)

```
de-068-schema-guard/
+-- README.md
+-- plan.md                        <- this file (v2)
+-- config/
|   +-- tables.yaml                  <- registered tables, criticality, SLA, hash-exclusion audit columns
|   +-- dq_rules.yaml                <- DQ rule definitions + thresholds
+-- data/
|   +-- generate_data.py             <- seed=68, v1+v2 partner feeds, defects
|   +-- samples/
+-- src/schema_guard/
|   +-- __init__.py                  <- exports SchemaGuard
|   +-- guard.py                     <- orchestrator: discover->fingerprint->detect->impact->narrate
|   +-- lineage_sources/
|   |   +-- system_lineage.py         <- [v2] system.access.table_lineage reader (PRIMARY)
|   |   +-- static_config.py          <- tables.yaml loader
|   |   +-- jobs_parser.py            <- [v2] Jobs API parser (stretch)
|   +-- fingerprint.py / detector.py / lineage.py / impact.py
|   +-- metadata_store.py / anomaly.py / narrator.py / audit.py
+-- src/pipelines/ (bronze_ingest.py, silver_transform.py, gold_publish.py)
+-- src/jobs/ (run_schema_guard.py, inject_fault.py --revert)
+-- app/streamlit_app.py             <- stretch only
+-- notebooks/ 01_setup_and_data_gen / 02_pipeline_happy_path /
|              03_schema_guard_demo / 04_dashboard_queries.sql
+-- tests/ test_fingerprint.py test_detector.py test_impact.py
+-- docs/ demo_script.md, test_evidence.md
```

---

## 12. Key Design Decisions, Assumptions & Risk Register

**Decisions (v1, kept)**

| Decision | Rationale |
|----------|-----------|
| SHA-256 over canonical JSON | Deterministic, collision-resistant, cheap |
| Rename via similarity heuristic | Honest limitation; flagged for human confirmation |
| Isolation Forest over deep learning | Fast, interpretable — but demoted to stretch on tiny data (v2) |
| Delta MERGE for metadata | Idempotent by key, ACID, time-travel audit |
| Dry-run + approval for all mutations | Meets "controlled approval"; zero silent data loss |

**v2 decisions**

| Decision | Rationale |
|----------|-----------|
| `system.access.table_lineage` primary | Already-maintained lineage = measured fact, zero parse errors, ~30 min saved |
| Deterministic template narrator | Demo can't break on an LLM outage; grounding by construction |
| z-scores over Isolation Forest (primary) | Statistically honest on <30 history rows; method recorded per score |
| DBSQL dashboard primary UI, Streamlit stretch | Highest UI points-per-minute; Streamlit deployment risk deferred |
| Work-package build order | Every MUST verified before the next starts — no integration debt at 3h |

**Risk register (pre-decided mitigations)**

| Risk | Mitigation (decide now, not at hour 2) |
|------|----------------------------------------|
| No `system.access` permissions in workspace | Static-config lineage (WP4 fallback) — rehearse both modes |
| No model connected / endpoint unavailable/slow | Template narrator is MUST and default; AI polish is opt-in via user-supplied `ModelConfig` with try/except fallback |
| MERGE fails on schema drift during demo | Intentional — DQ gate blocks visibly; that IS the demo story |
| Tiny anomaly history | Z-score method; label method honestly; IF only as stretch |
| Dashboard panel empty | Query written & run in `04_dashboard_queries.sql` before wiring widgets |
| Time overrun | Cut order: Streamlit → IF → Jobs parser → column lineage. NEVER cut WP1–WP6 |

**Assumptions:** Databricks workspace with Unity Catalog; single-user execution during demo; synthetic data only (no PII); LLM optional via Foundation Models/Unity Gateway.

---

## 13. Success Criteria (Reviewer Checklist)

- [ ] `01_setup_and_data_gen.ipynb` → all sample data + metadata tables exist
- [ ] `02_pipeline_happy_path.ipynb` → Bronze→Silver→Gold completes, reconciliation passes
- [ ] Re-run `02` → no duplicates (same batch_id), row counts identical — retry safety proven
- [ ] `03_schema_guard_demo.ipynb` → fault injected, detected, blast radius computed, incident scored P1 with score in 0.7–0.9
- [ ] Narrative every-claim-cites-evidence check passes (spot-check 3 claims)
- [ ] Dry-run action shown; approval recorded in `audit_log`
- [ ] Dashboard: all panels populated; SQL alert on freshness configured
- [ ] One-record trace: source file → bronze → silver → gold with audit timestamps
- [ ] No-silent-loss invariant: quarantine + silver = bronze
- [ ] `inject_fault.py --revert` restores clean state

---

## 14. Demo Narrative (5 minutes)

1. **(30s)** Problem: "Banking pipelines break silently when upstream schemas change."
2. **(45s)** Happy path: run pipeline, gold output, dashboard green, lineage already captured by Databricks — show the system-lineage edges.
3. **(60s)** Inject fault: rename + new column + type change + duplicate batch + malformed rows.
4. **(60s)** Detection: `guard.run()` → diff, blast radius (3 downstream tables), impact/risk scores, P1.
5. **(60s)** Grounded AI narrative: every line cites evidence; LLM polish noted as optional.
6. **(45s)** Human-in-loop: approve dry-run column-mapping update; audit trail.
7. **(20s)** Resolution: gold refresh gated, dashboard shows incident lifecycle; close on "no silent failures, no silent data loss."

---

*Plan v2.0 — prepared for Diggibyte AI Day Hackathon, DE-068. v1 author: team; v2 inputs: Databricks Genie Code review.*

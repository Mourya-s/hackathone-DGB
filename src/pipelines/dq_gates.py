"""Data quality gates — one pure function per check (plan Section 4.6).

Each check returns a CheckResult; the orchestrator persists all of them to
dq_results regardless of pass/fail, so a blocked gold publish is visible on
the dashboard, never a silent crash.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timezone


class QualityGateError(Exception):
    """Raised when a BLOCKING check fails. Caught by the orchestrator, which still
    commits the CheckResult + an audit_log row before propagating the red state."""


@dataclass
class CheckResult:
    run_id: str
    table_name: str
    check_name: str
    passed: bool
    metric_value: float
    threshold: float
    failed_rows: int
    checked_ts: datetime


def _now() -> datetime:
    return datetime.now(timezone.utc)


def check_completeness(df, run_id: str, table_name: str, column: str, max_null_rate: float) -> CheckResult:
    total = df.count()
    nulls = df.filter(df[column].isNull()).count()
    null_rate = (nulls / total) if total else 0.0
    return CheckResult(
        run_id=run_id,
        table_name=table_name,
        check_name="completeness",
        passed=null_rate <= max_null_rate,
        metric_value=null_rate,
        threshold=max_null_rate,
        failed_rows=nulls,
        checked_ts=_now(),
    )


def check_uniqueness(df, run_id: str, table_name: str, business_key: list[str]) -> CheckResult:
    total = df.count()
    distinct = df.select(*business_key).distinct().count()
    dup_rows = total - distinct
    return CheckResult(
        run_id=run_id,
        table_name=table_name,
        check_name="uniqueness",
        passed=dup_rows == 0,
        metric_value=float(dup_rows),
        threshold=0.0,
        failed_rows=dup_rows,
        checked_ts=_now(),
    )


def check_validity_non_negative(df, run_id: str, table_name: str, column: str) -> CheckResult:
    total = df.count()
    bad = df.filter(df[column] < 0).count()
    return CheckResult(
        run_id=run_id,
        table_name=table_name,
        check_name="validity",
        passed=bad == 0,
        metric_value=float(bad),
        threshold=0.0,
        failed_rows=bad,
        checked_ts=_now(),
    )


def check_validity_iso4217(df, run_id: str, table_name: str, column: str, valid_codes: list[str]) -> CheckResult:
    total = df.count()
    bad = df.filter(~df[column].isin(valid_codes)).count()
    return CheckResult(
        run_id=run_id,
        table_name=table_name,
        check_name="validity",
        passed=bad == 0,
        metric_value=float(bad),
        threshold=0.0,
        failed_rows=bad,
        checked_ts=_now(),
    )


def check_reconciliation(run_id: str, table_name: str, bronze_rows: int, silver_rows: int, quarantine_rows: int) -> CheckResult:
    """No-silent-loss invariant: bronze_rows == silver_rows + quarantine_rows."""
    diff = bronze_rows - (silver_rows + quarantine_rows)
    return CheckResult(
        run_id=run_id,
        table_name=table_name,
        check_name="reconciliation",
        passed=diff == 0,
        metric_value=float(diff),
        threshold=0.0,
        failed_rows=abs(diff),
        checked_ts=_now(),
    )


def persist_results(spark, catalog: str, guard_schema: str, results: list[CheckResult]) -> None:
    """Idempotent MERGE into dq_results on (run_id, table_name, check_name)."""
    from pyspark.sql import Row

    if not results:
        return
    rows = [
        Row(
            run_id=r.run_id,
            table_name=r.table_name,
            check_name=r.check_name,
            passed=r.passed,
            metric_value=r.metric_value,
            threshold=r.threshold,
            failed_rows=r.failed_rows,
            checked_ts=r.checked_ts,
        )
        for r in results
    ]
    df = spark.createDataFrame(rows)
    df.createOrReplaceTempView("_dq_results_staging")
    spark.sql(
        f"""
        MERGE INTO {catalog}.{guard_schema}.dq_results AS target
        USING _dq_results_staging AS source
        ON target.run_id = source.run_id
           AND target.table_name = source.table_name
           AND target.check_name = source.check_name
        WHEN MATCHED THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *
        """
    )

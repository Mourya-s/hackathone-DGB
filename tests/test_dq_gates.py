"""Unit tests for pure, Spark-independent logic in dq_gates.py."""

from datetime import datetime, timezone

from src.pipelines.dq_gates import CheckResult


def test_check_result_is_a_plain_dataclass():
    r = CheckResult(
        run_id="r1",
        table_name="silver_accounts",
        check_name="completeness",
        passed=True,
        metric_value=0.0,
        threshold=0.0,
        failed_rows=0,
        checked_ts=datetime.now(timezone.utc),
    )
    assert r.passed is True
    assert r.failed_rows == 0

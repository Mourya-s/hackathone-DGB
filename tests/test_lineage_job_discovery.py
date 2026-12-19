"""Unit tests for the plug-and-play job-scoped lineage discovery path.
Mocks spark.sql so these run without a cluster."""

from unittest.mock import MagicMock

from schema_guard.lineage import discover_lineage_for_job
from schema_guard.lineage_sources.system_lineage import discover_edges_for_job, discover_job_tables


def _mock_spark_with_rows(rows):
    spark = MagicMock()
    spark.sql.return_value.collect.return_value = rows
    return spark


def _row(source, target):
    return {"source_table_full_name": source, "target_table_full_name": target}


def test_discover_job_tables_returns_sorted_deduplicated():
    rows = [
        _row("cat.db.bronze_x", "cat.db.silver_x"),
        _row("cat.db.silver_x", "cat.db.gold_x"),
        _row("cat.db.bronze_x", "cat.db.silver_x"),  # duplicate
    ]
    spark = _mock_spark_with_rows(rows)
    result = discover_job_tables(spark, job_id=123)
    assert result["source_tables"] == ["cat.db.bronze_x", "cat.db.silver_x"]
    assert result["target_tables"] == ["cat.db.gold_x", "cat.db.silver_x"]


def test_discover_job_tables_returns_empty_on_exception_not_crash():
    spark = MagicMock()
    spark.sql.side_effect = Exception("PERMISSION_DENIED")
    result = discover_job_tables(spark, job_id=123)
    assert result == {"source_tables": [], "target_tables": []}


def test_discover_edges_for_job_tags_via_job_id():
    rows = [_row("cat.db.bronze_x", "cat.db.silver_x")]
    spark = _mock_spark_with_rows(rows)
    edges = discover_edges_for_job(spark, job_id=999)
    assert len(edges) == 1
    assert edges[0].via_job_id == 999
    assert edges[0].detection_mode == "SYSTEM_LINEAGE"
    assert edges[0].confidence == 1.0


def test_discover_lineage_for_job_no_fallback_when_unavailable():
    """Core requirement: an arbitrary job with no lineage recorded gets an
    explicit NO_LINEAGE_AVAILABLE result, never a silent static-config guess."""
    spark = MagicMock()
    spark.sql.side_effect = Exception("PERMISSION_DENIED")
    result = discover_lineage_for_job(spark, job_id=42)
    assert result.mode == "NO_LINEAGE_AVAILABLE"
    assert result.edges == []
    assert result.tables == {"source_tables": [], "target_tables": []}


def test_discover_lineage_for_job_reports_system_lineage_when_available():
    rows = [_row("cat.db.bronze_x", "cat.db.silver_x")]
    spark = _mock_spark_with_rows(rows)
    result = discover_lineage_for_job(spark, job_id=42)
    assert result.mode == "SYSTEM_LINEAGE"
    assert len(result.edges) == 1
    assert result.edges[0].via_job_id == 42

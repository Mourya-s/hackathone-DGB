"""Unit tests for the pure batch_id function in bronze_ingest.py."""

from datetime import date

from src.pipelines.bronze_ingest import compute_batch_id


def test_same_file_size_day_gives_same_batch_id():
    d = date(2026, 12, 19)
    a = compute_batch_id("accounts.csv", 1234, d)
    b = compute_batch_id("accounts.csv", 1234, d)
    assert a == b


def test_different_day_gives_different_batch_id():
    a = compute_batch_id("accounts.csv", 1234, date(2026, 12, 19))
    b = compute_batch_id("accounts.csv", 1234, date(2026, 12, 20))
    assert a != b


def test_different_size_gives_different_batch_id():
    d = date(2026, 12, 19)
    a = compute_batch_id("accounts.csv", 1234, d)
    b = compute_batch_id("accounts.csv", 9999, d)
    assert a != b

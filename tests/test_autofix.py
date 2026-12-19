"""Unit tests for schema_guard.autofix.

Pure-logic tests run against a throwaway temp directory tree (never the real
repo). Git-branch tests run against a throwaway temp git repo, never this
project's own repo — apply_fix_to_branch/validate_fix must never be tested
against real history.
"""

from __future__ import annotations

import subprocess
from pathlib import Path

import pytest

from schema_guard.autofix import (
    apply_fix_to_branch,
    build_fix_preview,
    find_candidate_files,
    render_preview_text,
    validate_fix,
)


@pytest.fixture
def fake_repo(tmp_path):
    """A minimal repo layout: src/pipelines/silver_transform.py referencing
    txn_id, plus a file OUTSIDE src/pipelines/ that AutoFix must never touch."""
    repo = tmp_path / "fake_repo"
    pipelines = repo / "src" / "pipelines"
    pipelines.mkdir(parents=True)
    other = repo / "src" / "schema_guard"
    other.mkdir(parents=True)

    (pipelines / "silver_transform.py").write_text(
        'window = Window.partitionBy("txn_id").orderBy(F.col("_ingestion_ts").desc())\n'
        'check_completeness(clean, run_id, "silver_transactions", "txn_id", 0.0)\n'
        '# a bare identifier use, not a string literal - must NOT be touched\n'
        "txn_id = 5\n",
        encoding="utf-8",
    )
    (other / "detector.py").write_text(
        '"""Example: txn_id -> transaction_id rename."""\n',
        encoding="utf-8",
    )
    return repo


def test_find_candidate_files_scoped_to_pipelines_only(fake_repo):
    files = find_candidate_files(str(fake_repo), "txn_id")
    assert len(files) == 1
    assert "silver_transform.py" in files[0]
    assert "detector.py" not in " ".join(files)


def test_find_candidate_files_whole_word_match_only(fake_repo):
    (fake_repo / "src" / "pipelines" / "other.py").write_text(
        'name = "txn_identifier"\n', encoding="utf-8"
    )
    files = find_candidate_files(str(fake_repo), "txn_id")
    assert all("other.py" not in f for f in files)


def test_build_fix_preview_only_string_literals(fake_repo):
    preview = build_fix_preview(str(fake_repo), "txn_id", "transaction_id")
    # 2 string-literal occurrences of "txn_id" in the fixture (the
    # partitionBy call and check_completeness's column_name argument).
    # The bare identifier assignment (txn_id = 5) must NOT be touched.
    assert len(preview.candidates) == 2
    assert all(c.old_text == '"txn_id"' for c in preview.candidates)
    assert not any("txn_id = 5" in c.context for c in preview.candidates)


def test_render_preview_text_shows_before_after(fake_repo):
    preview = build_fix_preview(str(fake_repo), "txn_id", "transaction_id")
    text = render_preview_text(preview)
    assert "txn_id" in text
    assert "transaction_id" in text
    assert "silver_transform.py" in text


def test_render_preview_text_empty_when_no_candidates(fake_repo):
    preview = build_fix_preview(str(fake_repo), "nonexistent_column", "whatever")
    text = render_preview_text(preview)
    assert "No candidate" in text


@pytest.fixture
def fake_git_repo(tmp_path):
    """A real (throwaway) git repo so apply_fix_to_branch/validate_fix can be
    tested against actual git operations without touching this project's repo."""
    repo = tmp_path / "fake_git_repo"
    pipelines = repo / "src" / "pipelines"
    pipelines.mkdir(parents=True)
    tests_dir = repo / "tests"
    tests_dir.mkdir()

    (pipelines / "silver_transform.py").write_text(
        'BUSINESS_KEY = "txn_id"\n', encoding="utf-8"
    )
    (tests_dir / "test_smoke.py").write_text(
        "def test_trivial():\n    assert True\n", encoding="utf-8"
    )

    subprocess.run(["git", "-C", str(repo), "init", "-q"], check=True)
    subprocess.run(["git", "-C", str(repo), "config", "user.email", "test@test.com"], check=True)
    subprocess.run(["git", "-C", str(repo), "config", "user.name", "Test"], check=True)
    subprocess.run(["git", "-C", str(repo), "add", "-A"], check=True)
    subprocess.run(["git", "-C", str(repo), "commit", "-q", "-m", "initial"], check=True)
    return repo


def test_apply_fix_to_branch_never_touches_current_branch(fake_git_repo):
    preview = build_fix_preview(str(fake_git_repo), "txn_id", "transaction_id")
    original_content = (fake_git_repo / "src" / "pipelines" / "silver_transform.py").read_text()

    result = apply_fix_to_branch(str(fake_git_repo), preview, "autofix/txn_id-rename")

    # Working tree (still on original branch) must be byte-identical to before.
    assert (fake_git_repo / "src" / "pipelines" / "silver_transform.py").read_text() == original_content
    assert result["branch"] == "autofix/txn_id-rename"
    assert "src/pipelines/silver_transform.py" in result["files_changed"][0] or \
        str(fake_git_repo / "src" / "pipelines" / "silver_transform.py") in result["files_changed"]


def test_apply_fix_to_branch_refuses_on_dirty_tree(fake_git_repo):
    (fake_git_repo / "src" / "pipelines" / "silver_transform.py").write_text(
        "uncommitted change\n", encoding="utf-8"
    )
    preview = build_fix_preview(str(fake_git_repo), "txn_id", "transaction_id")
    with pytest.raises(RuntimeError, match="not clean"):
        apply_fix_to_branch(str(fake_git_repo), preview, "autofix/should-not-happen")


def test_validate_fix_runs_tests_on_the_branch(fake_git_repo):
    preview = build_fix_preview(str(fake_git_repo), "txn_id", "transaction_id")
    apply_fix_to_branch(str(fake_git_repo), preview, "autofix/validate-test")
    result = validate_fix(str(fake_git_repo), "autofix/validate-test")
    assert result["passed"] is True

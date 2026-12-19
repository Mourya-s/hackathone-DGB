"""Human-in-the-loop AutoFix for a detected PROBABLE_RENAME (plan Section 6.2,
extended per hackathon conversation). Scope is deliberately narrow:

  - Only triggers on PROBABLE_RENAME changes (not ADDED/DROPPED/TYPE_CHANGE —
    those don't have an obvious one-line code fix; a rename does: swap the
    old column-name string literal for the new one).
  - Only scans/rewrites .py files under src/pipelines/ — the actual
    data-transformation code that breaks on a rename, not framework code
    like schema_guard/detector.py where the old name may appear only as a
    test fixture or docstring example, which this tool must never touch.
  - Never writes to the working tree directly. Approved fixes are applied
    on a fresh git branch (created from the current HEAD), inspected there,
    and left for a human to merge — this tool never pushes, merges, or
    force-touches main/master.
  - Never touches a production table. This is a source-code fix, not a data
    mutation; the dry-run/approval machinery here is purely about rewriting
    .py files, nothing in Unity Catalog.

Flow: find_candidate_files() -> build_fix_preview() -> (human approves) ->
apply_fix_to_branch() -> validate_fix() -> record to audit_log.
"""

from __future__ import annotations

import re
import subprocess
from dataclasses import dataclass, field
from pathlib import Path

SUPPORTED_DIR = "src/pipelines"


@dataclass
class FixCandidate:
    file_path: str
    old_text: str
    new_text: str
    line_number: int
    context: str  # the full line, for the human to read


@dataclass
class FixPreview:
    old_column: str
    new_column: str
    candidates: list[FixCandidate]
    files_affected: list[str] = field(default_factory=list)

    def __post_init__(self):
        self.files_affected = sorted({c.file_path for c in self.candidates})


def find_candidate_files(repo_root: str, old_column: str) -> list[str]:
    """Every .py file under src/pipelines/ that contains old_column as a
    whole word (so 'txn_id' doesn't false-match inside 'txn_identifier').
    This is the ONLY directory AutoFix is allowed to touch."""
    pipelines_dir = Path(repo_root) / SUPPORTED_DIR
    if not pipelines_dir.exists():
        return []

    pattern = re.compile(rf"\b{re.escape(old_column)}\b")
    matches = []
    for path in sorted(pipelines_dir.glob("*.py")):
        text = path.read_text(encoding="utf-8")
        if pattern.search(text):
            matches.append(str(path))
    return matches


def build_fix_preview(repo_root: str, old_column: str, new_column: str) -> FixPreview:
    """Builds a before/after preview for every occurrence of old_column as a
    quoted string literal (e.g. "txn_id", 'txn_id') in the supported files.
    Only string-literal occurrences are touched — a bare identifier use
    (which would mean old_column is a Python variable name, not a column
    name) is deliberately left alone, since renaming that is a different,
    much riskier kind of edit this tool does not attempt."""
    files = find_candidate_files(repo_root, old_column)
    pattern = re.compile(rf'(["\']){re.escape(old_column)}\1')

    candidates = []
    for file_path in files:
        path = Path(file_path)
        lines = path.read_text(encoding="utf-8").splitlines()
        for i, line in enumerate(lines, start=1):
            for m in pattern.finditer(line):
                quote = m.group(1)
                old_text = f"{quote}{old_column}{quote}"
                new_text = f"{quote}{new_column}{quote}"
                candidates.append(
                    FixCandidate(
                        file_path=file_path,
                        old_text=old_text,
                        new_text=new_text,
                        line_number=i,
                        context=line.strip(),
                    )
                )

    return FixPreview(old_column=old_column, new_column=new_column, candidates=candidates)


def render_preview_text(preview: FixPreview) -> str:
    """Human-readable before/after diff text for the approval UI."""
    if not preview.candidates:
        return f"No candidate string-literal occurrences of '{preview.old_column}' found under {SUPPORTED_DIR}/."

    lines = [
        f"Proposed fix: rename column reference '{preview.old_column}' -> '{preview.new_column}'",
        f"Files affected: {len(preview.files_affected)}",
        "",
    ]
    for file_path in preview.files_affected:
        lines.append(f"  {file_path}")
        for c in preview.candidates:
            if c.file_path != file_path:
                continue
            lines.append(f"    line {c.line_number}:")
            lines.append(f"      - {c.context}")
            lines.append(f"      + {c.context.replace(c.old_text, c.new_text)}")
        lines.append("")
    return "\n".join(lines)


def _run_git(repo_root: str, *args: str) -> subprocess.CompletedProcess:
    return subprocess.run(
        ["git", "-C", repo_root, *args],
        capture_output=True, text=True, check=True,
    )


def apply_fix_to_branch(repo_root: str, preview: FixPreview, branch_name: str) -> dict:
    """Applies every candidate replacement to a NEW git branch, never to the
    current working tree's checked-out branch. Returns a summary dict.

    Precondition: the working tree must be clean (no uncommitted changes) —
    this function refuses to run otherwise, so it never mixes an unrelated
    in-progress edit into the fix commit.
    """
    status = _run_git(repo_root, "status", "--porcelain")
    if status.stdout.strip():
        raise RuntimeError(
            "Working tree is not clean; refusing to create an AutoFix branch on top of "
            "uncommitted changes. Commit or stash first."
        )

    original_branch = _run_git(repo_root, "rev-parse", "--abbrev-ref", "HEAD").stdout.strip()

    _run_git(repo_root, "checkout", "-b", branch_name)
    try:
        for file_path in preview.files_affected:
            path = Path(file_path)
            text = path.read_text(encoding="utf-8")
            for c in preview.candidates:
                if c.file_path == file_path:
                    text = text.replace(c.old_text, c.new_text)
            path.write_text(text, encoding="utf-8")

        _run_git(repo_root, "add", *preview.files_affected)
        _run_git(
            repo_root, "commit", "-m",
            f"AutoFix: rename '{preview.old_column}' -> '{preview.new_column}' "
            f"(SchemaGuard-detected PROBABLE_RENAME, human-approved)",
        )
        commit_hash = _run_git(repo_root, "rev-parse", "HEAD").stdout.strip()
    finally:
        _run_git(repo_root, "checkout", original_branch)

    return {
        "branch": branch_name,
        "commit": commit_hash,
        "files_changed": preview.files_affected,
        "original_branch": original_branch,
    }


def validate_fix(repo_root: str, branch_name: str, test_path: str = "tests/") -> dict:
    """Runs pytest against the branch's state (via git worktree, so the
    current working tree is never disturbed) and reports pass/fail. This is
    the 'validate the changes' step — a syntax-valid, test-passing fix is
    still just a proposal until a human merges the branch; this tool never
    merges it itself."""
    worktree_path = f"{repo_root}/.autofix_validate_{branch_name.replace('/', '_')}"
    try:
        _run_git(repo_root, "worktree", "add", worktree_path, branch_name)
        result = subprocess.run(
            ["python", "-m", "pytest", test_path, "-v"],
            cwd=worktree_path, capture_output=True, text=True,
        )
        return {
            "passed": result.returncode == 0,
            "stdout_tail": "\n".join(result.stdout.splitlines()[-20:]),
            "returncode": result.returncode,
        }
    finally:
        _run_git(repo_root, "worktree", "remove", worktree_path, "--force")

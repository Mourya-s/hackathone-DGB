"""Local counterpart to notebooks/06_schema_guard_demo.py's Step 7.

Runs OUTSIDE Databricks, against this machine's real git checkout of the
project. It never applies anything on its own authority: it first reads the
AUTOFIX_DECISION row the demo notebook wrote to audit_log for the given
incident_id, and refuses to proceed unless that decision was APPROVE.

Usage:
    python src/jobs/run_autofix_apply.py --incident-id SG-20261219-xxxxxxxx \
        --old-column txn_id --new-column transaction_id \
        --warehouse-id a4d3a0c272008341 --profile diggibyte
"""

from __future__ import annotations

import argparse
import json
import os
import subprocess
import sys

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "..", "src"))

from schema_guard.autofix import apply_fix_to_branch, build_fix_preview, validate_fix


def _run_sql(warehouse_id: str, profile: str, statement: str) -> dict:
    payload = json.dumps({"warehouse_id": warehouse_id, "statement": statement, "wait_timeout": "30s"})
    result = subprocess.run(
        ["databricks", "api", "post", "/api/2.0/sql/statements", "--profile", profile, "--json", payload],
        capture_output=True, text=True, env={**os.environ, "MSYS_NO_PATHCONV": "1"},
    )
    if result.returncode != 0:
        raise RuntimeError(f"SQL statement failed: {result.stderr}")
    return json.loads(result.stdout)


def get_recorded_decision(warehouse_id: str, profile: str, incident_id: str) -> str | None:
    """Reads the most recent AUTOFIX_DECISION outcome for this incident from
    the live audit_log. Returns 'APPROVED', 'REJECTED', or None if no
    decision has been recorded yet."""
    resp = _run_sql(
        warehouse_id, profile,
        f"""
        SELECT outcome FROM mourya_s.schema_guard.audit_log
        WHERE action = 'AUTOFIX_DECISION' AND object = '{incident_id}'
        ORDER BY ts DESC LIMIT 1
        """,
    )
    rows = resp.get("result", {}).get("data_array", [])
    return rows[0][0] if rows else None


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--incident-id", required=True)
    parser.add_argument("--old-column", default="txn_id")
    parser.add_argument("--new-column", default="transaction_id")
    parser.add_argument("--warehouse-id", default="a4d3a0c272008341")
    parser.add_argument("--profile", default="diggibyte")
    parser.add_argument("--repo-root", default=os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "..")))
    args = parser.parse_args()

    decision = get_recorded_decision(args.warehouse_id, args.profile, args.incident_id)
    print(f"Recorded decision for {args.incident_id}: {decision}")

    if decision != "APPROVED":
        print("No APPROVED decision found for this incident — refusing to apply anything.")
        return

    preview = build_fix_preview(args.repo_root, args.old_column, args.new_column)
    if not preview.candidates:
        print("No candidate occurrences found — nothing to apply.")
        return

    branch_name = f"autofix/{args.incident_id}-{args.old_column}-rename"
    apply_result = apply_fix_to_branch(args.repo_root, preview, branch_name)
    print(f"Applied fix on branch: {apply_result['branch']} (commit {apply_result['commit'][:8]})")
    print(f"Files changed: {apply_result['files_changed']}")
    print(f"Original branch ({apply_result['original_branch']}) left untouched.")

    validation = validate_fix(args.repo_root, branch_name)
    print(f"\nValidation (pytest on the branch): passed={validation['passed']}")
    print(validation["stdout_tail"])

    outcome = "SUCCESS" if validation["passed"] else "FAILURE"
    _run_sql(
        args.warehouse_id, args.profile,
        f"""
        INSERT INTO mourya_s.schema_guard.audit_log
        VALUES ('{args.incident_id}', current_timestamp(), 'framework', 'AUTOFIX_APPLIED',
                '{branch_name}', '{outcome}',
                'commit={apply_result["commit"]}, validation_passed={validation["passed"]}')
        """,
    )
    print(f"\nAudit trail updated: AUTOFIX_APPLIED, outcome={outcome}")
    print(f"\nReview the branch yourself before merging: git log {branch_name} -1 -p")


if __name__ == "__main__":
    main()

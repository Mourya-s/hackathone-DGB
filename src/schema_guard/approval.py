"""Human-in-the-loop approval gate for AutoFix (and, more generally, any
proposed action — plan Section 6.2's 'controlled approval' requirement).

Primary (guaranteed) interface: a Databricks notebook widget. The notebook
shows the fix preview, the human sets a widget to APPROVE or REJECT, and a
later cell reads it back. This never auto-proceeds — the widget's default
value is always REJECT, so a cell that runs without the human having looked
at it does nothing.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timezone

APPROVE = "APPROVE"
REJECT = "REJECT"


@dataclass
class ApprovalDecision:
    decision: str  # APPROVE | REJECT
    approver: str
    decided_ts: str
    reason: str | None = None


def create_approval_widget(dbutils, widget_name: str = "autofix_decision") -> None:
    """Call once, before showing the preview. Defaults to REJECT — a human
    must explicitly change it to APPROVE for anything to proceed."""
    dbutils.widgets.dropdown(widget_name, REJECT, [APPROVE, REJECT], "AutoFix decision")


def read_approval_decision(dbutils, approver: str, widget_name: str = "autofix_decision") -> ApprovalDecision:
    """Call in a later cell, after the human has had a chance to read the
    preview and set the widget."""
    decision = dbutils.widgets.get(widget_name)
    return ApprovalDecision(
        decision=decision,
        approver=approver,
        decided_ts=datetime.now(timezone.utc).isoformat(),
    )


def record_decision(spark, run_id: str, incident_id: str, decision: ApprovalDecision, detail: str) -> None:
    """Append-only audit trail entry for the approval decision itself —
    separate from whether the fix was later applied/validated."""
    outcome = "APPROVED" if decision.decision == APPROVE else "REJECTED"
    detail_escaped = f"{detail} | approver={decision.approver}".replace("'", "''")
    spark.sql(
        f"""
        INSERT INTO mourya_s.schema_guard.audit_log
        VALUES ('{run_id}', current_timestamp(), 'human:{decision.approver}', 'AUTOFIX_DECISION',
                '{incident_id}', '{outcome}', '{detail_escaped}')
        """
    )

"""Change Detection Engine (plan Section 4.2).

Pure, Spark-independent column-level schema diff. Operates on the same schema
dict shape as fingerprint.py (StructType.jsonValue()).
"""

from __future__ import annotations

import difflib
from dataclasses import dataclass

from schema_guard.fingerprint import DEFAULT_AUDIT_COLUMNS, _canonicalize_type

# NOTE: plan Section 4.2 originally specified > 0.8, but the plan's own named
# fault scenarios (txn_id->transaction_id = 0.50, fee->fee_amount = 0.46 with
# difflib.SequenceMatcher) never clear that bar. Recalibrated to 0.45, which
# still catches both named scenarios while staying well clear of unrelated
# column pairs (e.g. account_id/risk_tier = 0.21, account_id/balance = 0.24).
RENAME_SIMILARITY_THRESHOLD = 0.45


@dataclass
class ColumnChange:
    column_name: str
    change_type: str  # ADDED | DROPPED | TYPE_CHANGE | PROBABLE_RENAME | REORDERED
    old_value: str | None
    new_value: str | None
    confidence: float
    evidence: str


def _type_string(field: dict) -> str:
    return str(_canonicalize_type(field["type"]))


def _fields_by_name(schema_dict: dict, audit_columns: frozenset[str]) -> dict[str, dict]:
    return {
        f["name"]: f
        for f in schema_dict.get("fields", [])
        if f["name"] not in audit_columns
    }


def diff_schemas(
    old: dict,
    new: dict,
    audit_columns: frozenset[str] = DEFAULT_AUDIT_COLUMNS,
) -> list[ColumnChange]:
    """Column-level diff between two schema dicts. Pure function — no Spark needed.

    Detection order: TYPE_CHANGE for same-name columns, then ADDED/DROPPED for the
    remainder, then a rename heuristic pairs up leftover drops/adds by name
    similarity (PROBABLE_RENAME), then REORDERED is checked for the unchanged set.
    """
    old_fields = _fields_by_name(old, audit_columns)
    new_fields = _fields_by_name(new, audit_columns)

    old_names = set(old_fields)
    new_names = set(new_fields)

    changes: list[ColumnChange] = []

    common = old_names & new_names
    for name in common:
        old_type = _type_string(old_fields[name])
        new_type = _type_string(new_fields[name])
        if old_type != new_type:
            changes.append(
                ColumnChange(
                    column_name=name,
                    change_type="TYPE_CHANGE",
                    old_value=old_type,
                    new_value=new_type,
                    confidence=1.0,
                    evidence=f"Column '{name}' type changed: {old_type} -> {new_type}",
                )
            )

    dropped_names = old_names - new_names
    added_names = new_names - old_names

    # Rename heuristic: pair each dropped column with the best-matching added
    # column by name similarity + type equality. Confidence = similarity ratio.
    renamed_pairs: dict[str, str] = {}
    remaining_added = set(added_names)
    for old_name in sorted(dropped_names):
        old_type = _type_string(old_fields[old_name])
        best_match = None
        best_ratio = 0.0
        for new_name in sorted(remaining_added):
            new_type = _type_string(new_fields[new_name])
            if new_type != old_type:
                continue
            ratio = difflib.SequenceMatcher(None, old_name, new_name).ratio()
            if ratio > best_ratio:
                best_ratio = ratio
                best_match = new_name
        if best_match is not None and best_ratio > RENAME_SIMILARITY_THRESHOLD:
            renamed_pairs[old_name] = best_match
            remaining_added.discard(best_match)

    for old_name, new_name in renamed_pairs.items():
        ratio = difflib.SequenceMatcher(None, old_name, new_name).ratio()
        changes.append(
            ColumnChange(
                column_name=new_name,
                change_type="PROBABLE_RENAME",
                old_value=old_name,
                new_value=new_name,
                confidence=round(ratio, 2),
                evidence=(
                    f"Probable rename: '{old_name}' -> '{new_name}' "
                    f"(name similarity {ratio:.2f}, type unchanged: {_type_string(old_fields[old_name])})"
                ),
            )
        )

    for name in sorted(dropped_names - set(renamed_pairs.keys())):
        old_type = _type_string(old_fields[name])
        changes.append(
            ColumnChange(
                column_name=name,
                change_type="DROPPED",
                old_value=old_type,
                new_value=None,
                confidence=1.0,
                evidence=f"Column '{name}' ({old_type}) dropped",
            )
        )

    for name in sorted(remaining_added):
        new_type = _type_string(new_fields[name])
        changes.append(
            ColumnChange(
                column_name=name,
                change_type="ADDED",
                old_value=None,
                new_value=new_type,
                confidence=1.0,
                evidence=f"Column '{name}' ({new_type}) added",
            )
        )

    # REORDERED: informational only, for columns present in both with the same
    # type but a different ordinal position. Only check if no other change
    # already fired for that column (TYPE_CHANGE already covers same-name diffs).
    changed_names = {c.column_name for c in changes} | set(renamed_pairs.keys())
    unchanged_names = common - changed_names
    if unchanged_names and old_names == new_names:
        old_order = [f["name"] for f in old.get("fields", []) if f["name"] not in audit_columns]
        new_order = [f["name"] for f in new.get("fields", []) if f["name"] not in audit_columns]
        if old_order != new_order:
            changes.append(
                ColumnChange(
                    column_name="*",
                    change_type="REORDERED",
                    old_value=",".join(old_order),
                    new_value=",".join(new_order),
                    confidence=1.0,
                    evidence="Column order changed; no column add/drop/type-change detected",
                )
            )

    return changes


def change_summary(changes: list[ColumnChange]) -> str:
    """NO_CHANGE if the diff is empty, else a short comma-joined summary."""
    if not changes:
        return "NO_CHANGE"
    return ", ".join(f"{c.change_type}:{c.column_name}" for c in changes)

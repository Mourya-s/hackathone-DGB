"""Fault injection for the demo (plan Section 9, WP6). Renames the
`txn_id` column to `transaction_id` in the transactions source CSVs on the
Volume, simulating an upstream schema change a bank's partner system might
make without notice. Reversible via --revert so a rehearsal can reset state.

Run from a Databricks notebook:
    from jobs.inject_fault import inject, revert
    inject(spark, dbutils, volume_path="/Volumes/mourya_s/banking/source_files")
    # ... run the pipeline, observe detection ...
    revert(spark, dbutils, volume_path="/Volumes/mourya_s/banking/source_files")

Or as a script against local files (for local testing without a cluster):
    python src/jobs/inject_fault.py --dir data/samples
    python src/jobs/inject_fault.py --dir data/samples --revert
"""

from __future__ import annotations

import argparse
import csv
from pathlib import Path

TRANSACTION_FILES = ["transactions_batch1.csv", "transactions_batch2_late.csv"]
OLD_COLUMN = "txn_id"
NEW_COLUMN = "transaction_id"


def _rename_column_in_csv(path: Path, old_name: str, new_name: str) -> bool:
    """Returns True if a rename was performed, False if the file already has
    new_name (idempotent — running inject twice is a no-op, not a double-rename)."""
    with path.open(newline="", encoding="utf-8") as fh:
        reader = csv.reader(fh)
        rows = list(reader)

    if not rows:
        return False

    header = rows[0]
    if new_name in header:
        return False  # already renamed
    if old_name not in header:
        return False  # nothing to rename

    header[header.index(old_name)] = new_name

    with path.open("w", newline="", encoding="utf-8") as fh:
        writer = csv.writer(fh)
        writer.writerow(header)
        writer.writerows(rows[1:])

    return True


def inject_local(data_dir: str) -> list[str]:
    """Rename txn_id -> transaction_id in the local transactions CSVs. Returns
    the list of files actually changed."""
    changed = []
    for filename in TRANSACTION_FILES:
        path = Path(data_dir) / filename
        if path.exists() and _rename_column_in_csv(path, OLD_COLUMN, NEW_COLUMN):
            changed.append(str(path))
    return changed


def revert_local(data_dir: str) -> list[str]:
    """Rename transaction_id -> txn_id back, undoing inject_local."""
    changed = []
    for filename in TRANSACTION_FILES:
        path = Path(data_dir) / filename
        if path.exists() and _rename_column_in_csv(path, NEW_COLUMN, OLD_COLUMN):
            changed.append(str(path))
    return changed


def inject(spark, dbutils, volume_path: str) -> list[str]:
    """Same rename, applied to files already on a UC Volume (the live demo path).
    Downloads each file's content via dbutils.fs, rewrites it locally, re-uploads."""
    changed = []
    for filename in TRANSACTION_FILES:
        full_path = f"{volume_path}/{filename}"
        content = dbutils.fs.head(full_path, 10_000_000)
        lines = content.splitlines()
        if not lines:
            continue
        header = lines[0].split(",")
        if NEW_COLUMN in header:
            continue  # already injected
        if OLD_COLUMN not in header:
            continue
        header[header.index(OLD_COLUMN)] = NEW_COLUMN
        new_content = ",".join(header) + "\n" + "\n".join(lines[1:]) + "\n"
        dbutils.fs.put(full_path, new_content, overwrite=True)
        changed.append(full_path)
    return changed


def revert(spark, dbutils, volume_path: str) -> list[str]:
    """Undo inject(): transaction_id -> txn_id in the Volume's CSV files."""
    changed = []
    for filename in TRANSACTION_FILES:
        full_path = f"{volume_path}/{filename}"
        content = dbutils.fs.head(full_path, 10_000_000)
        lines = content.splitlines()
        if not lines:
            continue
        header = lines[0].split(",")
        if OLD_COLUMN in header:
            continue  # already reverted
        if NEW_COLUMN not in header:
            continue
        header[header.index(NEW_COLUMN)] = OLD_COLUMN
        new_content = ",".join(header) + "\n" + "\n".join(lines[1:]) + "\n"
        dbutils.fs.put(full_path, new_content, overwrite=True)
        changed.append(full_path)
    return changed


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--dir", default="data/samples", help="Local directory with the transactions CSVs")
    parser.add_argument("--revert", action="store_true", help="Undo the fault instead of injecting it")
    args = parser.parse_args()

    if args.revert:
        changed = revert_local(args.dir)
        action = "Reverted"
    else:
        changed = inject_local(args.dir)
        action = "Injected"

    if changed:
        print(f"{action} rename ({OLD_COLUMN} <-> {NEW_COLUMN}) in: {', '.join(changed)}")
    else:
        print(f"Nothing to do (no files changed) — already in the target state or files not found in {args.dir}")


if __name__ == "__main__":
    main()

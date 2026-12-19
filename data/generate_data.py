"""Synthetic banking data generator for DE-068 Schema Guard.

Produces three sources with deliberate defects, per plan Section 10:
  - accounts.csv            (~500 rows, batch file)
  - transactions_batch*.csv (~5,000 rows total, simulates a Delta-bound feed)
  - partners_feed_v1.json / partners_feed_v2.json (~200 records, schema evolves)

Fixed seed (68) for reproducibility. Run directly:
    python data/generate_data.py [--out-dir data/samples]
"""

from __future__ import annotations

import argparse
import csv
import json
import random
from datetime import datetime, timedelta
from pathlib import Path

SEED = 68
ACCOUNT_COUNT = 500
TRANSACTION_COUNT = 5000
PARTNER_COUNT = 200

CURRENCIES_VALID = ["USD", "EUR", "GBP", "INR", "JPY"]
CURRENCIES_INVALID = ["XXX", "ZZZ", "US"]
ACCOUNT_TYPES = ["CHECKING", "SAVINGS", "LOAN", "CREDIT"]
TXN_TYPES = ["DEBIT", "CREDIT", "TRANSFER", "FEE", "REFUND"]
CHANNELS = ["BRANCH", "ONLINE", "MOBILE", "ATM", "WIRE"]
STATUSES = ["ACTIVE", "DORMANT", "CLOSED"]


def _rand_date(rng: random.Random, start: datetime, end: datetime) -> datetime:
    delta = end - start
    return start + timedelta(seconds=rng.randint(0, int(delta.total_seconds())))


def generate_accounts(rng: random.Random) -> list[dict]:
    rows = []
    start = datetime(2020, 1, 1)
    end = datetime(2026, 12, 1)
    for i in range(1, ACCOUNT_COUNT + 1):
        account_id = f"ACC{i:06d}"
        row = {
            "account_id": account_id,
            "customer_name": f"Customer {i}",
            "account_type": rng.choice(ACCOUNT_TYPES),
            "balance": round(rng.uniform(-500, 250000), 2),
            "currency": rng.choice(CURRENCIES_VALID),
            "open_date": _rand_date(rng, start, end).strftime("%Y-%m-%d"),
            "status": rng.choice(STATUSES),
        }
        rows.append(row)

    # Defects, deterministic positions given the fixed seed.
    # 3 duplicate rows (same account_id re-appended).
    for dup_idx in (10, 150, 400):
        rows.append(dict(rows[dup_idx]))

    # 2 negative balances beyond the natural random range (force clearly-invalid).
    rows[5]["balance"] = -999999.99
    rows[6]["balance"] = -1.00

    # 1 malformed date.
    rows[20]["open_date"] = "2026-13-45"

    rng.shuffle(rows)
    return rows


def generate_transactions(rng: random.Random, batch_no: int, row_count: int, late_arrival: bool = False) -> list[dict]:
    rows = []
    start = datetime(2026, 11, 1)
    end = datetime(2026, 12, 19)
    for i in range(1, row_count + 1):
        txn_id = f"TXN{batch_no:02d}{i:07d}"
        row = {
            "txn_id": txn_id,
            "account_id": f"ACC{rng.randint(1, ACCOUNT_COUNT):06d}",
            "amount": round(rng.uniform(1, 50000), 2),
            "currency": rng.choice(CURRENCIES_VALID),
            "txn_type": rng.choice(TXN_TYPES),
            "timestamp": _rand_date(rng, start, end).strftime("%Y-%m-%dT%H:%M:%S"),
            "channel": rng.choice(CHANNELS),
        }
        rows.append(row)

    # 10 rows with invalid currency codes.
    invalid_positions = rng.sample(range(len(rows)), k=min(10, len(rows)))
    for pos in invalid_positions:
        rows[pos]["currency"] = rng.choice(CURRENCIES_INVALID)

    if late_arrival:
        # Simulate a late-arriving batch: timestamps predate batch 1's window.
        old_start = datetime(2026, 10, 1)
        old_end = datetime(2026, 10, 31)
        for row in rows:
            row["timestamp"] = _rand_date(rng, old_start, old_end).strftime("%Y-%m-%dT%H:%M:%S")

    return rows


def generate_partners_v1(rng: random.Random) -> list[dict]:
    rows = []
    for i in range(1, PARTNER_COUNT + 1):
        partner_id = f"PTR{i:04d}"
        rows.append(
            {
                "partner": {
                    "partner_id": partner_id,
                    "partner_name": f"Partner {i}",
                    "country": rng.choice(["US", "GB", "IN", "DE", "JP"]),
                    "fee": round(rng.uniform(0.1, 5.0), 2),
                },
                "facilities": [
                    {"facility_id": f"FAC{i:04d}{j}", "limit": round(rng.uniform(1000, 100000), 2)}
                    for j in range(rng.randint(1, 3))
                ],
            }
        )
    return rows


def generate_partners_v2(rng: random.Random, v1_rows: list[dict]) -> list[dict]:
    """Schema-evolution trigger: fee -> fee_amount, + new risk_tier field."""
    rows = []
    for record in v1_rows:
        partner = dict(record["partner"])
        fee = partner.pop("fee")
        partner["fee_amount"] = fee
        partner["risk_tier"] = rng.choice(["LOW", "MEDIUM", "HIGH"])
        rows.append({"partner": partner, "facilities": record["facilities"]})
    return rows


def write_csv(rows: list[dict], path: Path) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", newline="", encoding="utf-8") as fh:
        writer = csv.DictWriter(fh, fieldnames=list(rows[0].keys()))
        writer.writeheader()
        writer.writerows(rows)


def write_json(rows: list[dict], path: Path) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8") as fh:
        json.dump(rows, fh, indent=2)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--out-dir", default="data/samples", help="Output directory for generated files")
    args = parser.parse_args()

    out_dir = Path(args.out_dir)
    rng = random.Random(SEED)

    accounts = generate_accounts(rng)
    write_csv(accounts, out_dir / "accounts.csv")
    print(f"accounts.csv: {len(accounts)} rows")

    txn_batch1 = generate_transactions(rng, batch_no=1, row_count=4500)
    txn_batch2 = generate_transactions(rng, batch_no=2, row_count=500, late_arrival=True)
    write_csv(txn_batch1, out_dir / "transactions_batch1.csv")
    write_csv(txn_batch2, out_dir / "transactions_batch2_late.csv")
    print(f"transactions_batch1.csv: {len(txn_batch1)} rows")
    print(f"transactions_batch2_late.csv: {len(txn_batch2)} rows (late-arriving)")

    partners_v1 = generate_partners_v1(rng)
    partners_v2 = generate_partners_v2(rng, partners_v1)
    write_json(partners_v1, out_dir / "partners_feed_v1.json")
    write_json(partners_v2, out_dir / "partners_feed_v2.json")
    print(f"partners_feed_v1.json: {len(partners_v1)} records (schema v1: fee)")
    print(f"partners_feed_v2.json: {len(partners_v2)} records (schema v2: fee_amount + risk_tier)")

    print(f"\nAll files written to {out_dir.resolve()}")


if __name__ == "__main__":
    main()

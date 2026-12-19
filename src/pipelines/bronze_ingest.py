"""Bronze layer: raw ingestion, schema preserved as-is, retry-safe.

Plan Section 4.5 — deterministic `_batch_id = sha256(source_file + file_size + ingestion_date)`:
re-running the same file on the same day produces the same batch_id, so `INSERT OVERWRITE`
on that batch partition is provably a no-op on re-run (same rows, same batch_id).

Run from a Databricks notebook where `spark` and `dbutils` already exist:
    from pipelines.bronze_ingest import ingest_all
    ingest_all(spark, dbutils, volume_path="/Volumes/mourya_s/banking/source_files")
"""

from __future__ import annotations

import hashlib
from dataclasses import dataclass
from datetime import date, datetime

CATALOG = "mourya_s"
BANKING_SCHEMA = "banking"


@dataclass
class BronzeFile:
    source_file: str
    table_name: str
    fmt: str  # csv | json


BRONZE_FILES = [
    BronzeFile("accounts.csv", "bronze_accounts", "csv"),
    BronzeFile("transactions_batch1.csv", "bronze_transactions", "csv"),
    BronzeFile("transactions_batch2_late.csv", "bronze_transactions", "csv"),
    BronzeFile("partners_feed_v1.json", "bronze_partners", "json"),
]


def compute_batch_id(source_file: str, file_size: int, ingestion_date: date) -> str:
    """Deterministic batch id: same file + size + day -> same id, making re-runs a no-op."""
    key = f"{source_file}:{file_size}:{ingestion_date.isoformat()}"
    return hashlib.sha256(key.encode()).hexdigest()[:16]


def _file_size(dbutils, path: str) -> int:
    """File size in bytes via dbutils.fs, which works uniformly for UC Volumes and DBFS."""
    return dbutils.fs.ls(path)[0].size


def ingest_file(spark, dbutils, volume_path: str, bf: BronzeFile, ingestion_date: date | None = None) -> dict:
    """Ingest one source file into its Bronze Delta table. Idempotent per (file, size, day)."""
    from pyspark.sql import functions as F

    ingestion_date = ingestion_date or date.today()
    full_path = f"{volume_path}/{bf.source_file}"
    target_table = f"{CATALOG}.{BANKING_SCHEMA}.{bf.table_name}"

    file_size = _file_size(dbutils, full_path)
    batch_id = compute_batch_id(bf.source_file, file_size, ingestion_date)

    if bf.fmt == "csv":
        df = spark.read.option("header", "true").option("inferSchema", "true").csv(full_path)
    elif bf.fmt == "json":
        df = spark.read.option("multiLine", "true").json(full_path)
    else:
        raise ValueError(f"Unsupported format: {bf.fmt}")

    df = (
        df.withColumn("_ingestion_ts", F.current_timestamp())
        .withColumn("_source_file", F.lit(bf.source_file))
        .withColumn("_batch_id", F.lit(batch_id))
        .withColumn("_ingestion_date", F.lit(ingestion_date.isoformat()).cast("date"))
    )

    table_exists = spark.catalog.tableExists(target_table)
    if table_exists:
        existing_batch = (
            spark.table(target_table)
            .filter(F.col("_batch_id") == batch_id)
            .limit(1)
            .count()
        )
        if existing_batch > 0:
            # Same file, same size, same day already ingested: no-op, not a duplicate append.
            row_count = spark.table(target_table).filter(F.col("_batch_id") == batch_id).count()
            return {
                "table": target_table,
                "source_file": bf.source_file,
                "batch_id": batch_id,
                "rows_written": row_count,
                "status": "SKIPPED_DUPLICATE_BATCH",
            }

    (
        df.write.format("delta")
        .mode("append")
        .option("mergeSchema", "true")
        .partitionBy("_ingestion_date")
        .saveAsTable(target_table)
    )

    return {
        "table": target_table,
        "source_file": bf.source_file,
        "batch_id": batch_id,
        "rows_written": df.count(),
        "status": "INGESTED",
    }


def ingest_all(spark, dbutils, volume_path: str, ingestion_date: date | None = None) -> list[dict]:
    results = [ingest_file(spark, dbutils, volume_path, bf, ingestion_date) for bf in BRONZE_FILES]
    return results

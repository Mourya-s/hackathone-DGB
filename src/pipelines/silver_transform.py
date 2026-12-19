"""Silver layer: validated, deduplicated, typed; business keys enforced; DQ gates applied;
rejects go to quarantine, never silently dropped (plan Section 3, 4.5, 4.6).

Run from a Databricks notebook:
    from pipelines.silver_transform import transform_all
    results = transform_all(spark, run_id=run_id)
"""

from __future__ import annotations

import json
from datetime import datetime, timezone

from pyspark.sql import functions as F
from pyspark.sql.window import Window

from pipelines.dq_gates import (
    check_completeness,
    check_reconciliation,
    check_uniqueness,
    check_validity_iso4217,
    check_validity_non_negative,
    persist_results,
)

CATALOG = "mourya_s"
BANKING_SCHEMA = "banking"
GUARD_SCHEMA = "schema_guard"
VALID_CURRENCIES = ["USD", "EUR", "GBP", "INR", "JPY"]


def _quarantine(spark, df, source_table: str, reason: str, check_name: str):
    """Append rejected rows to banking.quarantine as JSON, with a reason and check name."""
    if df.limit(1).count() == 0:
        return 0
    cols = [c for c in df.columns if not c.startswith("_")]
    quarantine_df = (
        df.select(F.to_json(F.struct(*cols)).alias("record"), F.col("_batch_id").alias("batch_id"))
        .withColumn("source_table", F.lit(source_table))
        .withColumn("rejection_reason", F.lit(reason))
        .withColumn("check_name", F.lit(check_name))
        .withColumn("quarantined_ts", F.current_timestamp())
        .select("source_table", "batch_id", "record", "rejection_reason", "check_name", "quarantined_ts")
    )
    quarantine_df.write.format("delta").mode("append").saveAsTable(f"{CATALOG}.{BANKING_SCHEMA}.quarantine")
    return quarantine_df.count()


def transform_accounts(spark, run_id: str) -> dict:
    bronze = spark.table(f"{CATALOG}.{BANKING_SCHEMA}.bronze_accounts")
    bronze_rows = bronze.count()

    # Dedup on business key (account_id), keep latest by _ingestion_ts. Dropped duplicates
    # are quarantined, not silently discarded (plan Section 0.4 rule 1: no silent loss).
    window = Window.partitionBy("account_id").orderBy(F.col("_ingestion_ts").desc())
    ranked = bronze.withColumn("_rn", F.row_number().over(window))
    deduped = ranked.filter(F.col("_rn") == 1).drop("_rn")
    dup_rows = ranked.filter(F.col("_rn") > 1).drop("_rn")
    quarantined_dups = _quarantine(spark, dup_rows, "silver_accounts", "duplicate account_id", "uniqueness")

    # Validity: balance >= 0, open_date parses.
    valid_balance = deduped.filter(F.col("balance") >= 0)
    rejected_balance = deduped.filter(F.col("balance") < 0)
    quarantined_balance = _quarantine(spark, rejected_balance, "silver_accounts", "balance < 0", "validity")

    # try_to_date tolerates malformed input (returns NULL) instead of raising under ANSI mode.
    valid_date = valid_balance.withColumn(
        "_open_date_parsed", F.expr("try_to_date(open_date, 'yyyy-MM-dd')")
    )
    rejected_date = valid_date.filter(F.col("_open_date_parsed").isNull())
    quarantined_date = _quarantine(spark, rejected_date, "silver_accounts", "malformed open_date", "validity")
    clean = valid_date.filter(F.col("_open_date_parsed").isNotNull()).drop("_open_date_parsed")

    clean.write.format("delta").mode("overwrite").option("mergeSchema", "true").saveAsTable(
        f"{CATALOG}.{BANKING_SCHEMA}.silver_accounts"
    )

    silver_rows = clean.count()
    quarantine_rows = quarantined_dups + quarantined_balance + quarantined_date

    results = [
        check_completeness(clean, run_id, "silver_accounts", "account_id", 0.0),
        check_uniqueness(clean, run_id, "silver_accounts", ["account_id"]),
        check_validity_non_negative(clean, run_id, "silver_accounts", "balance"),
        check_reconciliation(run_id, "silver_accounts", bronze_rows, silver_rows, quarantine_rows),
    ]
    persist_results(spark, CATALOG, GUARD_SCHEMA, results)

    return {
        "table": "silver_accounts",
        "bronze_rows": bronze_rows,
        "silver_rows": silver_rows,
        "quarantine_rows": quarantine_rows,
        "reconciled": bronze_rows == silver_rows + quarantine_rows,
    }


def transform_transactions(spark, run_id: str) -> dict:
    bronze = spark.table(f"{CATALOG}.{BANKING_SCHEMA}.bronze_transactions")
    bronze_rows = bronze.count()

    window = Window.partitionBy("txn_id").orderBy(F.col("_ingestion_ts").desc())
    ranked = bronze.withColumn("_rn", F.row_number().over(window))
    deduped = ranked.filter(F.col("_rn") == 1).drop("_rn")
    dup_rows = ranked.filter(F.col("_rn") > 1).drop("_rn")
    quarantined_dups = _quarantine(spark, dup_rows, "silver_transactions", "duplicate txn_id", "uniqueness")

    valid_currency = deduped.filter(F.col("currency").isin(VALID_CURRENCIES))
    rejected_currency = deduped.filter(~F.col("currency").isin(VALID_CURRENCIES))
    quarantined_currency = _quarantine(spark, rejected_currency, "silver_transactions", "invalid currency code", "validity")
    quarantined = quarantined_dups + quarantined_currency

    clean = valid_currency
    clean.write.format("delta").mode("overwrite").option("mergeSchema", "true").saveAsTable(
        f"{CATALOG}.{BANKING_SCHEMA}.silver_transactions"
    )

    silver_rows = clean.count()

    results = [
        check_completeness(clean, run_id, "silver_transactions", "txn_id", 0.0),
        check_uniqueness(clean, run_id, "silver_transactions", ["txn_id"]),
        check_validity_iso4217(clean, run_id, "silver_transactions", "currency", VALID_CURRENCIES),
        check_reconciliation(run_id, "silver_transactions", bronze_rows, silver_rows, quarantined),
    ]
    persist_results(spark, CATALOG, GUARD_SCHEMA, results)

    return {
        "table": "silver_transactions",
        "bronze_rows": bronze_rows,
        "silver_rows": silver_rows,
        "quarantine_rows": quarantined,
        "reconciled": bronze_rows == silver_rows + quarantined,
    }


def transform_partners(spark, run_id: str) -> dict:
    bronze = spark.table(f"{CATALOG}.{BANKING_SCHEMA}.bronze_partners")
    bronze_rows = bronze.count()

    # Nested JSON: flatten partner.* fields for Silver. mergeSchema tolerates v1/v2 drift;
    # DQ schema gate (not fired here since bronze_partners is only v1 in the happy path).
    flat = bronze.select(
        "partner.*",
        "facilities",
        "_ingestion_ts",
        "_source_file",
        "_batch_id",
    )

    window = Window.partitionBy("partner_id").orderBy(F.col("_ingestion_ts").desc())
    ranked = flat.withColumn("_rn", F.row_number().over(window))
    deduped = ranked.filter(F.col("_rn") == 1).drop("_rn")
    dup_rows = ranked.filter(F.col("_rn") > 1).drop("_rn")
    quarantined_dups = _quarantine(spark, dup_rows, "silver_partners", "duplicate partner_id", "uniqueness")

    deduped.write.format("delta").mode("overwrite").option("mergeSchema", "true").saveAsTable(
        f"{CATALOG}.{BANKING_SCHEMA}.silver_partners"
    )

    silver_rows = deduped.count()

    results = [
        check_completeness(deduped, run_id, "silver_partners", "partner_id", 0.0),
        check_uniqueness(deduped, run_id, "silver_partners", ["partner_id"]),
        check_reconciliation(run_id, "silver_partners", bronze_rows, silver_rows, quarantined_dups),
    ]
    persist_results(spark, CATALOG, GUARD_SCHEMA, results)

    return {
        "table": "silver_partners",
        "bronze_rows": bronze_rows,
        "silver_rows": silver_rows,
        "quarantine_rows": quarantined_dups,
        "reconciled": bronze_rows == silver_rows + quarantined_dups,
    }


def transform_all(spark, run_id: str) -> list[dict]:
    return [
        transform_accounts(spark, run_id),
        transform_transactions(spark, run_id),
        transform_partners(spark, run_id),
    ]

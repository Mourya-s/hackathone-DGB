"""Gold layer: curated, aggregated, BI-ready. Partition-level full recompute — idempotent
by design (plan Section 4.5). Publish is gated on the reconciliation invariant holding for
every Silver table in this run; if not, raise QualityGateError but still let the caller
decide whether to persist dq_results/audit rows before propagating (done in the orchestrator).
"""

from __future__ import annotations

from pyspark.sql import functions as F

from pipelines.dq_gates import QualityGateError

CATALOG = "mourya_s"
BANKING_SCHEMA = "banking"


def publish_customer_360(spark) -> dict:
    accounts = spark.table(f"{CATALOG}.{BANKING_SCHEMA}.silver_accounts")
    txns = spark.table(f"{CATALOG}.{BANKING_SCHEMA}.silver_transactions")

    txn_agg = txns.groupBy("account_id").agg(
        F.count("*").alias("txn_count"),
        F.sum("amount").alias("total_txn_amount"),
        F.max("timestamp").alias("last_txn_ts"),
    )

    gold = accounts.join(txn_agg, on="account_id", how="left").select(
        "account_id",
        "customer_name",
        "account_type",
        "balance",
        "currency",
        "status",
        F.coalesce("txn_count", F.lit(0)).alias("txn_count"),
        F.coalesce("total_txn_amount", F.lit(0.0)).alias("total_txn_amount"),
        "last_txn_ts",
    )

    gold.write.format("delta").mode("overwrite").option("mergeSchema", "true").saveAsTable(
        f"{CATALOG}.{BANKING_SCHEMA}.gold_customer_360"
    )
    return {"table": "gold_customer_360", "rows": gold.count()}


def publish_daily_txn_summary(spark) -> dict:
    txns = spark.table(f"{CATALOG}.{BANKING_SCHEMA}.silver_transactions")

    gold = (
        txns.withColumn("txn_date", F.to_date("timestamp"))
        .groupBy("txn_date", "txn_type", "channel")
        .agg(
            F.count("*").alias("txn_count"),
            F.sum("amount").alias("total_amount"),
            F.avg("amount").alias("avg_amount"),
        )
    )

    gold.write.format("delta").mode("overwrite").option("mergeSchema", "true").saveAsTable(
        f"{CATALOG}.{BANKING_SCHEMA}.gold_daily_txn_summary"
    )
    return {"table": "gold_daily_txn_summary", "rows": gold.count()}


def publish_risk_exposure(spark) -> dict:
    accounts = spark.table(f"{CATALOG}.{BANKING_SCHEMA}.silver_accounts")
    txns = spark.table(f"{CATALOG}.{BANKING_SCHEMA}.silver_transactions")

    txn_volatility = txns.groupBy("account_id").agg(
        F.stddev("amount").alias("amount_stddev"),
        F.count("*").alias("txn_count"),
    )

    gold = accounts.join(txn_volatility, on="account_id", how="left").select(
        "account_id",
        "account_type",
        "balance",
        F.coalesce("amount_stddev", F.lit(0.0)).alias("amount_stddev"),
        F.coalesce("txn_count", F.lit(0)).alias("txn_count"),
        F.when(F.col("balance") < 0, F.lit("HIGH"))
        .when(F.col("balance") < 1000, F.lit("MEDIUM"))
        .otherwise(F.lit("LOW"))
        .alias("risk_tier"),
    )

    gold.write.format("delta").mode("overwrite").option("mergeSchema", "true").saveAsTable(
        f"{CATALOG}.{BANKING_SCHEMA}.gold_risk_exposure"
    )
    return {"table": "gold_risk_exposure", "rows": gold.count()}


def publish_all(spark, silver_results: list[dict]) -> list[dict]:
    """silver_results: the list returned by silver_transform.transform_all(), used to
    enforce the reconciliation gate before any Gold table is written."""
    unreconciled = [r["table"] for r in silver_results if not r["reconciled"]]
    if unreconciled:
        raise QualityGateError(
            f"Reconciliation failed for {unreconciled} — Gold publish BLOCKED, not silently skipped."
        )

    return [
        publish_customer_360(spark),
        publish_daily_txn_summary(spark),
        publish_risk_exposure(spark),
    ]

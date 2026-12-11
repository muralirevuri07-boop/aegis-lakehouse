"""PySpark transforms: bronze -> silver -> gold, plus at-scale hash-chain verification."""
from __future__ import annotations

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

GENESIS = "GENESIS"


def recompute_hash_col() -> F.Column:
    """Same recipe as events.canonical(): fields joined with '|' then SHA-256."""
    return F.sha2(
        F.concat_ws(
            "|",
            F.col("prev_hash"),
            F.col("event_id"),
            F.col("event_ts"),
            F.col("agent_id"),
            F.col("action"),
            F.format_string("%.2f", F.col("amount")),
            F.col("risk_score").cast("string"),
            F.col("decision"),
        ),
        256,
    )


def to_silver(bronze: DataFrame) -> DataFrame:
    """Deduplicate on event_id, type the timestamp, add analysis columns."""
    latest = Window.partitionBy("event_id").orderBy(F.col("seq").desc())
    deduped = (
        bronze.withColumn("_rn", F.row_number().over(latest)).filter("_rn = 1").drop("_rn")
    )
    return (
        deduped.withColumn("event_time", F.to_timestamp("event_ts"))
        .withColumn("event_date", F.to_date("event_time"))
        .withColumn("event_hour", F.hour("event_time"))
        .withColumn("is_off_hours", (F.col("event_hour") < 7) | (F.col("event_hour") >= 20))
        .withColumn("is_blocked", F.col("decision") == "BLOCK")
        .withColumn("is_review", F.col("decision") == "REVIEW")
    )


def verify_chain(df: DataFrame) -> DataFrame:
    """Per-agent chain verification. Adds hash_ok, link_ok and chain_ok columns."""
    w = Window.partitionBy("agent_id").orderBy("seq")
    expected_prev = F.coalesce(F.lag("event_hash").over(w), F.lit(GENESIS))
    return (
        df.withColumn("expected_prev_hash", expected_prev)
        .withColumn("hash_ok", recompute_hash_col() == F.col("event_hash"))
        .withColumn("link_ok", F.col("prev_hash") == F.col("expected_prev_hash"))
        .withColumn("chain_ok", F.col("hash_ok") & F.col("link_ok"))
    )


def first_break_per_agent(verified: DataFrame) -> DataFrame:
    return (
        verified.filter(~F.col("chain_ok"))
        .groupBy("agent_id")
        .agg(F.min("seq").alias("first_broken_seq"), F.count("*").alias("broken_rows"))
    )


def gold_agent_daily_risk(silver: DataFrame) -> DataFrame:
    return silver.groupBy("agent_id", "event_date").agg(
        F.count("*").alias("actions"),
        F.sum(F.col("is_blocked").cast("int")).alias("blocked"),
        F.sum(F.col("is_review").cast("int")).alias("reviewed"),
        F.round(F.avg("risk_score"), 2).alias("avg_risk"),
        F.max("risk_score").alias("max_risk"),
        F.round(F.sum(F.when(F.col("is_blocked"), F.col("amount")).otherwise(0.0)), 2).alias(
            "blocked_amount"
        ),
    )


def gold_action_summary(silver: DataFrame) -> DataFrame:
    return silver.groupBy("action").agg(
        F.count("*").alias("actions"),
        F.sum(F.col("is_blocked").cast("int")).alias("blocked"),
        F.sum(F.col("is_review").cast("int")).alias("reviewed"),
        F.round(F.avg("risk_score"), 2).alias("avg_risk"),
    )

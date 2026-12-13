"""
A small local stand-in for the Databricks pipelines, used ONLY by the tests.

It reads the generated release folders like Auto Loader would, then imitates what AUTO CDC does
(SCD1 = latest row per key by sequence, SCD2 = one version per real change), so the shared wallet360 logic
can be checked end to end on a laptop with plain PySpark. On Databricks the real pipelines do this work.
"""
from __future__ import annotations

import glob
import os
import sys

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from wallet360 import features, identity, silver
from wallet360.config import DEFAULT_RULE_CONFIG


def _files(root: str, sub: str, max_day: int) -> list[str]:
    out = []
    for d in range(1, max_day + 1):
        out += sorted(glob.glob(os.path.join(root, "releases", f"day_{d:02d}", sub, "**", "*.*"), recursive=True))
    return out


def _read(spark: SparkSession, files: list[str], fmt: str) -> DataFrame:
    rdr = spark.read.option("header", True) if fmt == "csv" else spark.read.option("mode", "PERMISSIVE")
    df = (rdr.csv(files) if fmt == "csv" else rdr.json(files)).select("*", F.col("_metadata.file_path").alias("source_file"))
    df = df.withColumn("ingested_at", F.current_timestamp())
    if "_rescued_data" not in df.columns:
        df = df.withColumn("_rescued_data", F.lit(None).cast("string"))
    return df


def bronze(spark: SparkSession, root: str, max_day: int = 31) -> dict:
    ev = _read(spark, _files(root, "events", max_day), "json")
    for c in ["amount_unit", "original_txn_id", "counterparty_account_id", "merchant_id", "wallet_account_id",
              "event_id", "txn_id", "event_type", "status", "event_ts", "amount", "source_system"]:
        if c not in ev.columns:
            ev = ev.withColumn(c, F.lit(None).cast("string"))
    return {
        "wallet_events": ev,
        "wallet_customers": _read(spark, _files(root, "wallet_customers", max_day), "csv"),
        "bank_customers": _read(spark, _files(root, "bank_customers", max_day), "csv"),
        "kyc_records": _read(spark, _files(root, "kyc_records", max_day), "json"),
        "bank_links": _read(spark, _files(root, "bank_links", max_day), "csv"),
    }


def scd1(df: DataFrame, key: str, seq_cols: list[str]) -> DataFrame:
    w = Window.partitionBy(key).orderBy(*[F.col(c).desc_nulls_last() for c in seq_cols])
    return df.withColumn("_rn", F.row_number().over(w)).where("_rn = 1").drop("_rn")


def scd2(df: DataFrame, key: str, seq: str, tracked: list[str]) -> DataFrame:
    """Imitates AUTO CDC SCD2 with apply_as_deletes(op='DELETE') and track_history_except audit columns."""
    w = Window.partitionBy(key).orderBy(seq)
    x = (df.dropDuplicates([key, seq])
           .withColumn("_h", F.sha2(F.to_json(F.struct(*tracked)), 256))
           .withColumn("_del", F.col("op") == "DELETE")
           .withColumn("_prev_h", F.lag("_h").over(w)).withColumn("_prev_del", F.lag("_del").over(w))
           .where(F.col("_prev_h").isNull() | (F.col("_h") != F.col("_prev_h")) | F.col("_del") | F.col("_prev_del")))
    x = x.withColumn("__START_AT", F.col(seq)).withColumn("__END_AT", F.lead(seq).over(w))
    return x.where(~F.col("_del")).drop("_h", "_del", "_prev_h", "_prev_del")


def _m(df: DataFrame) -> DataFrame:
    """Materialise a layer once (tests only), like a table on Databricks, so later steps don't recompute it."""
    return df.localCheckpoint(eager=True)


def silver_layer(b: dict) -> dict:
    typed = silver.type_wallet_events(b["wallet_events"])
    valid = _m(silver.valid_events(typed))   # bronze ingested_at is stored on Databricks: fix it once here too
    wallet_txn = scd1(valid, "txn_id", silver.TXN_SEQUENCE_COLUMNS).drop("dq_failures", "_rescued_data")
    wc = silver.clean_wallet_customers(b["wallet_customers"])
    bc = silver.clean_bank_customers(b["bank_customers"])
    dim_wallet = scd2(wc, "wallet_account_id", "updated_at", ["full_name", "phone", "email", "dob", "kyc_level", "city"])
    dim_bank = scd2(bc, "cif_id", "updated_at", ["full_name", "phone", "email", "dob", "citizenship_no", "city", "branch_code"])
    kyc = scd1(silver.clean_kyc_records(b["kyc_records"]), "kyc_ref", ["verified_at", "ingested_at"])
    links = scd1(silver.clean_bank_links(b["bank_links"]), "link_id", ["updated_at", "ingested_at"])
    wallet_txn = _m(wallet_txn)
    return {"typed": typed, "valid": valid, "wallet_txn": wallet_txn, "quarantine": _m(silver.quarantined_events(typed)),
            "dim_wallet_customer": _m(dim_wallet), "dim_bank_customer": _m(dim_bank), "kyc_record": _m(kyc),
            "bank_link": _m(links), "refund_link": _m(features.refund_link(wallet_txn))}


def identity_layer(spark: SparkSession, s: dict, decisions: DataFrame | None = None, previous: dict | None = None) -> dict:
    cur = lambda df: df.where("__END_AT IS NULL")
    out = identity.resolve(spark, cur(s["dim_wallet_customer"]), cur(s["dim_bank_customer"]), s["kyc_record"],
                           s["bank_link"], decisions, previous)
    for k in ("xref", "master", "edges"):
        out[k] = _m(out[k])
    return out


def gold_layer(s: dict, idr: dict, cfg: dict | None = None) -> dict:
    cfg = cfg or DEFAULT_RULE_CONFIG
    fact = _m(features.build_fact(s["wallet_txn"], s["dim_wallet_customer"], idr["xref"]))
    changes = features.phone_changes(s["dim_wallet_customer"])
    flags = _m(features.risk_flags(fact, s["refund_link"], idr["master"], changes, idr["xref"], cfg))
    summary = features.daily_risk_summary(fact, flags, s["quarantine"])
    return {"fact": fact, "flags": flags, "velocity": features.customer_velocity(fact), "summary": summary,
            "flag_rate": features.daily_flag_rate(summary),
            "profile": features.person_risk_profile(idr["master"], fact, flags),
            "dq": features.dq_daily_summary(s["quarantine"], s["wallet_txn"])}


def spark_session() -> SparkSession:
    # Spark launches Python workers from PATH by default; on Windows that is often a different
    # interpreter without pyspark ("Python worker failed to connect back"), so pin the current one.
    os.environ["PYSPARK_PYTHON"] = sys.executable
    os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable
    return (SparkSession.builder.master("local[2]").appName("wallet360-tests")
            .config("spark.sql.session.timeZone", "UTC").config("spark.sql.shuffle.partitions", "4")
            .config("spark.ui.enabled", "false")
            .config("spark.driver.memory", os.environ.get("WALLET360_SPARK_MEMORY", "3g"))
            .config("spark.sql.ansi.enabled", "true").getOrCreate())

"""
SILVER wallet transactions + quarantine.

wallet_events (bronze)
   -> wallet_events_typed_v   type + normalise once; every DQ rule evaluated once into dq_failures
        -> wallet_txn_quarantine   rows with any failure (kept forever, with reason codes)
        -> wallet_events_valid_v   rows with no failure
             -> wallet_txn         AUTO CDC SCD1 keyed on txn_id: duplicates, retries and out-of-order
                                   status events collapse to one row = the latest state by EVENT time
The cleaning logic lives in src/wallet360/silver.py so pytest runs the same code locally.
"""
from pyspark import pipelines as dp
from pyspark.sql import functions as F

from wallet360 import silver

BRONZE = f"{spark.conf.get('catalog')}.{spark.conf.get('bronze_schema')}"


@dp.temporary_view(name="wallet_events_typed_v")
@dp.expect_all(silver.DQ_RULES)  # warn-level: pass/fail counts per rule appear in the pipeline event log
def wallet_events_typed_v():
    bronze = spark.readStream.option("skipChangeCommits", "true").table(f"{BRONZE}.wallet_events")
    return silver.type_wallet_events(bronze)


@dp.table(
    name="wallet_txn_quarantine",
    comment="Rejected wallet events with reason codes (dq_failures, primary_reason). Never dropped; "
            "fix the rule and full-refresh silver to reprocess.",
    cluster_by=["arrival_date"],
)
def wallet_txn_quarantine():
    return silver.quarantined_events(spark.readStream.table("wallet_events_typed_v"))


@dp.temporary_view(name="wallet_events_valid_v")
def wallet_events_valid_v():
    return silver.valid_events(spark.readStream.table("wallet_events_typed_v"))


dp.create_streaming_table(
    name="wallet_txn",
    comment="One row per txn_id, latest state by event time. Exact duplicates, retries and "
            "out-of-order status events collapsed. Amounts in exact paisa (BIGINT).",
    cluster_by=["event_date_npt", "wallet_account_id"],
)

dp.create_auto_cdc_flow(
    target="wallet_txn",
    source="wallet_events_valid_v",
    keys=["txn_id"],
    # event time decides; status_rank breaks ties; file + event id make every copy unique
    sequence_by=F.struct(*silver.TXN_SEQUENCE_COLUMNS),
    except_column_list=["_rescued_data", "dq_failures"],
    stored_as_scd_type=1,
)

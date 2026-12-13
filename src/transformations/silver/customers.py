"""
SILVER customer-side tables from the three identity sources plus bank links and merchants.

  dim_wallet_customer  AUTO CDC SCD2  (history of phone, KYC level, city ... per wallet)
  dim_bank_customer    AUTO CDC SCD2  (history per CIF)
  kyc_record           AUTO CDC SCD1  (latest KYC record per kyc_ref)
  bank_link            AUTO CDC SCD1  (latest state per link)
  merchant             AUTO CDC SCD1

Phones, emails and citizenship numbers are normalised BEFORE CDC, so a value re-sent in another format
('+977-984...' vs '984...') does not open a fake SCD2 version.

phone and citizenship_no carry a column MASK (wallet360/governance.py): the schema of each target is derived from
the same cleaning code at definition time, with the mask added, so declared schema and data can never drift.
Run the setup job once first: it creates the mask functions and the entitlement table.
"""
from pyspark import pipelines as dp
from pyspark.sql import functions as F

from wallet360 import governance, silver

BRONZE = f"{spark.conf.get('catalog')}.{spark.conf.get('bronze_schema')}"
MASK_FNS = f"{spark.conf.get('catalog')}.{spark.conf.get('silver_schema')}"   # where the mask functions live


def _bronze(name):
    return spark.readStream.option("skipChangeCommits", "true").table(f"{BRONZE}.{name}")


def _clean_shape(clean_fn, bronze_name):
    """Schema only: the cleaning function applied to the (empty) bronze table, never executed."""
    return clean_fn(spark.read.table(f"{BRONZE}.{bronze_name}").limit(0))


def _scd2_schema(clean_fn, bronze_name):
    shape = governance.scd2_target_schema(_clean_shape(clean_fn, bronze_name), ["op"], "updated_at")
    return governance.ddl_with_masks(shape, MASK_FNS)


# ---------------------------------------------------------------- wallet customers (SCD2)
@dp.temporary_view(name="wallet_customers_clean_v")
@dp.expect_all_or_drop({"wallet_id_present": "wallet_account_id IS NOT NULL",
                        "updated_at_present": "updated_at IS NOT NULL"})
@dp.expect_all({"phone_parsed": "op = 'DELETE' OR phone IS NOT NULL",
                "valid_kyc_level": "op = 'DELETE' OR kyc_level IN ('MIN', 'FULL')",
                "valid_op": "op IN ('UPSERT', 'DELETE')"})
def wallet_customers_clean_v():
    return silver.clean_wallet_customers(_bronze("wallet_customers"))


dp.create_streaming_table(
    name="dim_wallet_customer",
    comment="SCD2 history per wallet. Current row: __END_AT IS NULL. A phone change opens a new version. "
            "phone is masked for users without an entry in silver.pii_entitlements.",
    schema=_scd2_schema(silver.clean_wallet_customers, "wallet_customers"),
)
dp.create_auto_cdc_flow(
    target="dim_wallet_customer",
    source="wallet_customers_clean_v",
    keys=["wallet_account_id"],
    sequence_by="updated_at",                       # out-of-order files still land in event order
    apply_as_deletes=F.expr("op = 'DELETE'"),       # a closed wallet ends its current version
    except_column_list=["op"],
    stored_as_scd_type=2,
    track_history_except_column_list=silver.AUDIT_COLUMNS,  # a re-send with only a new timestamp is not a change
)


# ---------------------------------------------------------------- bank customers (SCD2)
@dp.temporary_view(name="bank_customers_clean_v")
@dp.expect_all_or_drop({"cif_present": "cif_id IS NOT NULL", "updated_at_present": "updated_at IS NOT NULL"})
@dp.expect_all({"phone_parsed": "phone IS NOT NULL", "citizenship_present": "citizenship_no IS NOT NULL"})
def bank_customers_clean_v():
    return silver.clean_bank_customers(_bronze("bank_customers"))


dp.create_streaming_table(name="dim_bank_customer",
                          comment="SCD2 history per bank CIF. phone and citizenship_no are masked (pii_entitlements).",
                          schema=_scd2_schema(silver.clean_bank_customers, "bank_customers"))
dp.create_auto_cdc_flow(
    target="dim_bank_customer", source="bank_customers_clean_v", keys=["cif_id"], sequence_by="updated_at",
    apply_as_deletes=F.expr("op = 'DELETE'"), except_column_list=["op"], stored_as_scd_type=2,
    track_history_except_column_list=silver.AUDIT_COLUMNS,
)


# ---------------------------------------------------------------- KYC records (SCD1)
@dp.temporary_view(name="kyc_records_clean_v")
@dp.expect_all_or_drop({"kyc_ref_present": "kyc_ref IS NOT NULL", "verified_at_present": "verified_at IS NOT NULL"})
@dp.expect_all({"dob_parsed": "dob IS NOT NULL", "citizenship_present": "citizenship_no IS NOT NULL"})
def kyc_records_clean_v():
    return silver.clean_kyc_records(_bronze("kyc_records"))


dp.create_streaming_table(
    name="kyc_record", comment="Latest agent KYC record per kyc_ref. phone and citizenship_no are masked.",
    schema=governance.ddl_with_masks(_clean_shape(silver.clean_kyc_records, "kyc_records").schema, MASK_FNS))
dp.create_auto_cdc_flow(target="kyc_record", source="kyc_records_clean_v", keys=["kyc_ref"],
                        sequence_by=F.struct("verified_at", "ingested_at"), stored_as_scd_type=1)


# ---------------------------------------------------------------- bank links (SCD1)
@dp.temporary_view(name="bank_links_clean_v")
@dp.expect_all_or_drop({"link_present": "link_id IS NOT NULL AND wallet_account_id IS NOT NULL AND cif_id IS NOT NULL"})
def bank_links_clean_v():
    return silver.clean_bank_links(_bronze("bank_links"))


dp.create_streaming_table(name="bank_link", comment="Latest state of each wallet-to-bank link.")
dp.create_auto_cdc_flow(target="bank_link", source="bank_links_clean_v", keys=["link_id"],
                        sequence_by=F.struct("updated_at", "ingested_at"), stored_as_scd_type=1)


# ---------------------------------------------------------------- merchants (SCD1)
@dp.temporary_view(name="merchants_clean_v")
def merchants_clean_v():
    return _bronze("merchants").select(
        F.upper(F.trim("merchant_id")).alias("merchant_id"), F.trim("merchant_name").alias("merchant_name"),
        F.trim("mcc").alias("mcc"), F.trim("category").alias("category"), F.initcap(F.trim("city")).alias("city"),
        F.upper(F.trim("risk_category")).alias("risk_category"), "ingested_at", "source_file")


dp.create_streaming_table(name="merchant", comment="Merchant reference.")
dp.create_auto_cdc_flow(target="merchant", source="merchants_clean_v", keys=["merchant_id"],
                        sequence_by="ingested_at", stored_as_scd_type=1)

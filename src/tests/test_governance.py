"""Column masks: the schemas the pipelines declare (with MASK clauses) must match what the code produces."""
import re

from pyspark.sql import functions as F

from wallet360 import governance, silver

FS = "cat.silver"   # placeholder function schema (never a real catalog)

# Column lists observed with DESCRIBE on the deployed AUTO CDC targets (before masks were added).
LIVE_DIM_WALLET = ["wallet_account_id", "full_name", "phone", "email", "dob", "kyc_level", "city", "updated_at",
                   "ingested_at", "source_file", "__START_AT", "__END_AT"]
LIVE_DIM_BANK = ["cif_id", "full_name", "phone", "email", "dob", "citizenship_no", "city", "branch_code", "updated_at",
                 "ingested_at", "source_file", "__START_AT", "__END_AT"]
LIVE_KYC = ["kyc_ref", "name_on_document", "phone", "citizenship_no", "dob", "district", "linked_wallet_account_id",
            "agent_id", "verified_at", "ingested_at", "source_file"]


def _bronze_like(spark, cols):
    """An empty bronze table: every source column STRING, plus the lineage columns."""
    ddl = ", ".join(f"`{c}` string" for c in cols) + ", ingested_at timestamp, source_file string, _rescued_data string"
    return spark.createDataFrame([], ddl)


def _without_masks(ddl: str) -> str:
    return re.sub(r" MASK [\w.]+", "", ddl)


def test_ddl_masks_only_personal_columns(spark):
    schema = spark.createDataFrame([], "person_id string, phone string, citizenship_no string, n bigint, "
                                       "amount decimal(18,2), ids array<string>").schema
    ddl = governance.ddl_with_masks(schema, FS)
    assert "`phone` string MASK cat.silver.mask_phone" in ddl
    assert "`citizenship_no` string MASK cat.silver.mask_citizenship" in ddl
    assert ddl.count(" MASK ") == 2
    # without the MASK clauses the DDL parses back to the same schema
    assert spark.createDataFrame([], _without_masks(ddl)).schema == schema


def test_scd2_schemas_match_the_deployed_tables(spark):
    wc = silver.clean_wallet_customers(_bronze_like(
        spark, ["wallet_account_id", "full_name", "phone", "email", "dob", "kyc_level", "city", "op", "updated_at"]))
    bc = silver.clean_bank_customers(_bronze_like(
        spark, ["cif_id", "first_name", "middle_name", "last_name", "mobile_no", "email", "dob", "citizenship_no",
                "address_city", "branch_code", "op", "updated_at"]))
    w = governance.scd2_target_schema(wc, ["op"], "updated_at")
    b = governance.scd2_target_schema(bc, ["op"], "updated_at")
    assert w.fieldNames() == LIVE_DIM_WALLET
    assert b.fieldNames() == LIVE_DIM_BANK
    assert str(w["__START_AT"].dataType) == str(w["updated_at"].dataType)
    assert governance.masked_columns(b) == ["phone", "citizenship_no"]


def test_kyc_schema_matches_the_deployed_table(spark):
    k = silver.clean_kyc_records(_bronze_like(
        spark, ["kyc_ref", "name_on_document", "phone", "citizenship_no", "dob", "district",
                "linked_wallet_account_id", "agent_id", "verified_at"]))
    assert k.schema.fieldNames() == LIVE_KYC


def test_mask_functions_read_the_entitlement_table():
    stmts = governance.setup_statements(FS)
    table, has_access, phone, cit = stmts
    assert "CREATE TABLE IF NOT EXISTS cat.silver.pii_entitlements" in table
    for fn, cls in ((phone, "PHONE"), (cit, "CITIZENSHIP")):
        assert "FROM cat.silver.pii_entitlements" in fn and "current_user()" in fn
        assert f"IN ('{cls}', 'ALL')" in fn and "expires_at" in fn
    # the parameter must not share a name with a column, or `pii_class IN (pii_class, ...)` is always true
    assert "requested_class" in has_access


def test_set_mask_statements(spark):
    schema = spark.createDataFrame([], "person_id string, phone string, citizenship_no string").schema
    assert governance.set_mask_statements("cat.silver.person_master", schema, FS) == [
        "ALTER TABLE cat.silver.person_master ALTER COLUMN `phone` SET MASK cat.silver.mask_phone",
        "ALTER TABLE cat.silver.person_master ALTER COLUMN `citizenship_no` SET MASK cat.silver.mask_citizenship",
    ]


def test_mask_expressions_hide_all_but_the_tail(spark):
    """The masking expressions themselves (entitlement lookup replaced by FALSE), run in Spark SQL."""
    row = spark.range(1).select(
        F.expr("concat(repeat('*', greatest(length('9841234567') - 3, 0)), right('9841234567', 3))").alias("p"),
        F.expr("concat(repeat('X', greatest(length('27017512345') - 2, 0)), right('27017512345', 2))").alias("c"),
    ).first()
    assert row.p == "*******567" and row.c == "XXXXXXXXX45"

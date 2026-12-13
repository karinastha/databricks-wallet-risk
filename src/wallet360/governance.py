"""
Personal-data protection: column masks on phone and citizenship numbers, driven by an ENTITLEMENT TABLE.

Free Edition has no account console, so no groups to test with `is_account_group_member()`. Instead, who may see
raw values is data: `<catalog>.silver.pii_entitlements` lists principals (user e-mails or service principals) per
class of data (PHONE, CITIZENSHIP or ALL), with an optional expiry. The mask functions look the caller up there:

    mask_phone('9841234567')        -> '9841234567' for an entitled user, '*******567' for everyone else
    mask_citizenship('27017512345') -> '27017512345' for an entitled user, 'XXXXXXXXX45' for everyone else

Where masks are attached:
  * pipeline tables (silver dims, kyc_record, gold fact and person_risk_profile): in the table SCHEMA, because a
    pipeline owns its tables' definition. `ddl_with_masks` builds that schema from the DataFrame the pipeline
    returns, so the declared schema can never drift from the code.
  * job tables (person_master, identity_records): `ALTER TABLE ... SET MASK` after each write.

The pipeline and job owner is seeded as entitled (00_setup): identity matching and the SIM-swap rule compare raw
phone and citizenship numbers. Everyone else, including dashboard viewers, sees masked values. The dashboard is
published WITHOUT embedded credentials so the mask is evaluated for each viewer.
"""
from __future__ import annotations

from pyspark.sql import DataFrame
from pyspark.sql.types import StructField, StructType

from wallet360.config import PII_MASKS

PII_CLASSES = ("PHONE", "CITIZENSHIP", "ALL")
MASK_CLASS = {"mask_phone": "PHONE", "mask_citizenship": "CITIZENSHIP"}


# ----------------------------------------------------------------------------- schema with masks (pipelines)
def ddl_with_masks(schema: StructType, function_schema: str, masks: dict = PII_MASKS) -> str:
    """StructType -> DDL column list, with `MASK <function_schema>.<fn>` on every personal-data column."""
    cols = []
    for f in schema.fields:
        col = f"`{f.name}` {f.dataType.simpleString()}"
        if f.name in masks:
            col += f" MASK {function_schema}.{masks[f.name]}"
        cols.append(col)
    return ", ".join(cols)


def masked_columns(schema: StructType, masks: dict = PII_MASKS) -> list[str]:
    return [f.name for f in schema.fields if f.name in masks]


def scd2_target_schema(clean: DataFrame, except_columns: list[str], sequence_by: str) -> StructType:
    """Schema AUTO CDC gives an SCD2 target: source columns minus except_column_list, plus __START_AT/__END_AT."""
    seq_type = clean.schema[sequence_by].dataType
    fields = [f for f in clean.schema.fields if f.name not in except_columns]
    return StructType(fields + [StructField("__START_AT", seq_type), StructField("__END_AT", seq_type)])


# ----------------------------------------------------------------------------- SQL (setup + job tables)
def _entitled(fs: str, pii_class: str) -> str:
    return (f"EXISTS (SELECT 1 FROM {fs}.pii_entitlements e WHERE lower(e.principal) = lower(current_user()) "
            f"AND e.pii_class IN ('{pii_class}', 'ALL') "
            f"AND (e.expires_at IS NULL OR e.expires_at > current_timestamp()))")


def setup_statements(function_schema: str) -> list[str]:
    """Idempotent DDL: entitlement table, access-check function and the two mask functions."""
    fs = function_schema
    return [
        f"""CREATE TABLE IF NOT EXISTS {fs}.pii_entitlements (
              principal STRING NOT NULL, pii_class STRING NOT NULL, granted_by STRING, granted_at TIMESTAMP,
              expires_at TIMESTAMP, reason STRING)
            COMMENT 'Who may see raw personal data (phone, citizenship_no). Read by the column-mask functions. \
Free Edition has no groups, so entitlements are rows here: insert to grant, delete (or expire) to revoke.'""",
        f"""CREATE OR REPLACE FUNCTION {fs}.has_pii_access(requested_class STRING)
            RETURNS BOOLEAN
            COMMENT 'TRUE when current_user() has an unexpired entitlement for this class (PHONE, CITIZENSHIP) or ALL'
            RETURN EXISTS (SELECT 1 FROM {fs}.pii_entitlements e
                           WHERE lower(e.principal) = lower(current_user())
                             AND e.pii_class IN (requested_class, 'ALL')
                             AND (e.expires_at IS NULL OR e.expires_at > current_timestamp()))""",
        f"""CREATE OR REPLACE FUNCTION {fs}.mask_phone(phone STRING)
            RETURNS STRING
            COMMENT 'Column mask: raw phone for entitled users, otherwise only the last 3 digits'
            RETURN CASE WHEN phone IS NULL THEN NULL
                        WHEN {_entitled(fs, 'PHONE')} THEN phone
                        ELSE concat(repeat('*', greatest(length(phone) - 3, 0)), right(phone, 3)) END""",
        f"""CREATE OR REPLACE FUNCTION {fs}.mask_citizenship(citizenship_no STRING)
            RETURNS STRING
            COMMENT 'Column mask: raw citizenship number for entitled users, otherwise only the last 2 digits'
            RETURN CASE WHEN citizenship_no IS NULL THEN NULL
                        WHEN {_entitled(fs, 'CITIZENSHIP')} THEN citizenship_no
                        ELSE concat(repeat('X', greatest(length(citizenship_no) - 2, 0)), right(citizenship_no, 2)) END""",
    ]


def constraint_statement(function_schema: str) -> str:
    allowed = ", ".join(f"'{c}'" for c in PII_CLASSES)
    return (f"ALTER TABLE {function_schema}.pii_entitlements "
            f"ADD CONSTRAINT valid_pii_class CHECK (pii_class IN ({allowed}))")


def seed_owner_statement(function_schema: str) -> str:
    """The pipeline/job owner needs raw values (matching, SIM-swap rule): entitle the user who runs setup."""
    return f"""
MERGE INTO {function_schema}.pii_entitlements t
USING (SELECT current_user() AS principal) s
ON lower(t.principal) = lower(s.principal) AND t.pii_class = 'ALL'
WHEN NOT MATCHED THEN INSERT (principal, pii_class, granted_by, granted_at, expires_at, reason)
  VALUES (s.principal, 'ALL', 'setup', current_timestamp(), NULL,
          'pipeline and job owner: identity matching and the SIM-swap rule compare raw phone and citizenship numbers')
"""


def set_mask_statements(table: str, schema: StructType, function_schema: str, masks: dict = PII_MASKS) -> list[str]:
    return [f"ALTER TABLE {table} ALTER COLUMN `{c}` SET MASK {function_schema}.{masks[c]}"
            for c in masked_columns(schema, masks)]

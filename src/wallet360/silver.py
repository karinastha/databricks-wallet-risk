"""
Silver-layer cleaning logic, shared by the Lakeflow pipeline (src/transformations/silver) and the local tests.

Every function takes a DataFrame shaped like the bronze table and returns a typed DataFrame. Nothing here
reads or writes tables, so the same code runs in the pipeline and in pytest.
"""
from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F

from wallet360.config import EVENT_TYPES, MIDDLE_NAME_TOKENS, NEPAL_TZ, UNIT_BY_SOURCE

# ----------------------------------------------------------------------------- data-quality rules
# Each predicate must be TRUE for a good row. A row failing any rule goes to quarantine with ALL failed rule
# names in dq_failures; the first one (dict order = priority) is kept as primary_reason for reporting.
DQ_RULES = {
    "PARSE_ERROR": "event_id IS NOT NULL AND txn_id IS NOT NULL",
    "NULL_WALLET": "wallet_account_id IS NOT NULL",
    # an event cannot happen after it was ingested (10 min clock-skew allowance); deterministic per row
    "BAD_TIMESTAMP": "event_ts IS NOT NULL AND event_ts <= ingested_at + INTERVAL 10 MINUTES",
    "UNKNOWN_EVENT_TYPE": "event_type IN (" + ", ".join(f"'{t}'" for t in EVENT_TYPES) + ")",
    "UNKNOWN_UNIT": "amount_unit_resolved IS NOT NULL",
    "UNIT_CONFLICT": "NOT unit_conflict",
    "UNPARSEABLE_AMOUNT": "amount_paisa IS NOT NULL OR amount_unit_resolved IS NULL OR unit_conflict",
    "NON_POSITIVE_AMOUNT": "amount_paisa IS NULL OR amount_paisa > 0",
    "REFUND_WITHOUT_REF": "event_type <> 'REFUND' OR original_txn_id IS NOT NULL",
}

_UNIT_CASE = "CASE source_system " + " ".join(f"WHEN '{k}' THEN '{v}'" for k, v in UNIT_BY_SOURCE.items()) + " END"

# Timestamps arrive in three styles: '+05:45' offset (app), 'Z' UTC (partner), naive Nepal time (USSD).
_EVENT_TS = (
    "CASE WHEN event_ts_raw RLIKE '(Z|[+-][0-9]{2}:[0-9]{2})$' THEN try_cast(event_ts_raw AS TIMESTAMP) "
    f"ELSE to_utc_timestamp(try_cast(event_ts_raw AS TIMESTAMP), '{NEPAL_TZ}') END"
)


def type_wallet_events(bronze: DataFrame) -> DataFrame:
    """Bronze wallet events -> typed events with amount_paisa, UTC event_ts, arrival_date and dq_failures."""
    step1 = bronze.selectExpr(
        "event_id",
        "upper(trim(txn_id)) AS txn_id",
        "upper(trim(event_type)) AS event_type",
        "upper(trim(status)) AS status",
        "upper(trim(wallet_account_id)) AS wallet_account_id",
        "upper(trim(counterparty_account_id)) AS counterparty_account_id",
        "merchant_id",
        "nullif(upper(trim(original_txn_id)), '') AS original_txn_id",
        "source_system", "channel", "device_id", "geo_city", "idempotency_key",
        "cast(event_ts AS STRING) AS event_ts_raw",
        "regexp_replace(trim(cast(amount AS STRING)), ',', '') AS amount_clean",
        "upper(trim(amount_unit)) AS amount_unit_declared",
        f"coalesce(upper(trim(amount_unit)), {_UNIT_CASE}) AS amount_unit_resolved",
        "try_cast(regexp_extract(source_file, 'arrival_date=([0-9]{4}-[0-9]{2}-[0-9]{2})', 1) AS DATE) AS arrival_date",
        "source_file", "ingested_at", "_rescued_data",
    )
    typed = step1.selectExpr(
        "*",
        f"{_EVENT_TS} AS event_ts",
        "amount_unit_declared IS NULL AS unit_inferred",
        "coalesce(amount_unit_declared = 'PAISA' AND amount_clean LIKE '%.%', false) AS unit_conflict",
        "CASE WHEN amount_unit_resolved = 'PAISA' THEN try_cast(amount_clean AS BIGINT) "
        "     WHEN amount_unit_resolved = 'NPR' THEN cast(round(try_cast(amount_clean AS DECIMAL(18,2)) * 100) AS BIGINT) "
        "END AS amount_paisa",
    )
    return add_dq_failures(typed)


def add_dq_failures(df: DataFrame, rules: dict = DQ_RULES) -> DataFrame:
    # coalesce(predicate, false): a NULL predicate must count as a FAILURE, never as a silent pass.
    checks = [F.when(~F.coalesce(F.expr(p), F.lit(False)), F.lit(name)) for name, p in rules.items()]
    failures = F.filter(F.array(*checks), lambda x: x.isNotNull())
    return df.withColumn("dq_failures", failures).withColumn("primary_reason", F.expr("try_element_at(dq_failures, 1)"))


def valid_events(typed: DataFrame) -> DataFrame:
    """Rows that pass every rule, with the columns AUTO CDC needs for ordering."""
    return (
        typed.where("size(dq_failures) = 0")
        .withColumn("status_rank", F.expr("CASE status WHEN 'INITIATED' THEN 1 WHEN 'REVERSED' THEN 3 ELSE 2 END"))
        .withColumn("event_date_npt", F.to_date(F.from_utc_timestamp("event_ts", NEPAL_TZ)))
        .withColumn("is_late", F.col("arrival_date") > F.date_add("event_date_npt", 1))
        .withColumn("amount_npr", (F.col("amount_paisa") / 100).cast("decimal(18,2)"))
        .drop("event_ts_raw", "amount_clean", "amount_unit_declared", "unit_conflict", "primary_reason")
    )


def quarantined_events(typed: DataFrame) -> DataFrame:
    return typed.where("size(dq_failures) > 0").withColumn("quarantined_at", F.current_timestamp())


# Ordering for AUTO CDC on txn_id: event time decides, status breaks ties, file/event id make it unique.
TXN_SEQUENCE_COLUMNS = ["event_ts", "status_rank", "ingested_at", "source_file", "event_id"]


# ----------------------------------------------------------------------------- normalisation helpers
def norm_phone(c) -> Column:
    """Any Nepali mobile format -> 10 digits ('+977-984-1234567' -> '9841234567'); otherwise NULL."""
    d = F.regexp_replace(F.col(c) if isinstance(c, str) else c, r"[^0-9]", "")
    return (F.when((F.length(d) == 13) & d.startswith("977"), F.substring(d, 4, 10))
             .when(F.length(d) == 10, d))


def name_tokens(c) -> Column:
    """'THAPA, SITA KUMARI' and 'Sita Thapa' -> ['sita', 'thapa'] (lower, no punctuation, no middle names, sorted)."""
    col = F.col(c) if isinstance(c, str) else c
    cleaned = F.regexp_replace(F.regexp_replace(F.lower(col), r"\.", ""), r"[^a-z]+", " ")
    toks = F.filter(F.split(F.trim(cleaned), " "),
                    lambda t: (t != "") & ~t.isin(MIDDLE_NAME_TOKENS))
    return F.array_sort(F.array_distinct(toks))


def display_name(c) -> Column:
    """'THAPA, SITA KUMARI' -> 'Sita Kumari Thapa'."""
    col = F.trim(F.col(c) if isinstance(c, str) else c)
    reordered = F.when(F.instr(col, ",") > 0,
                       F.concat_ws(" ", F.trim(F.substring_index(col, ",", -1)), F.trim(F.substring_index(col, ",", 1))))
    return F.initcap(F.lower(F.coalesce(reordered, col)))


def digits(c) -> Column:
    return F.nullif(F.regexp_replace(F.col(c), r"[^0-9]", ""), F.lit(""))


def clean_email(c) -> Column:
    return F.nullif(F.lower(F.trim(F.col(c))), F.lit(""))


# ----------------------------------------------------------------------------- customer sources
def clean_wallet_customers(bronze: DataFrame) -> DataFrame:
    return bronze.select(
        F.upper(F.trim("wallet_account_id")).alias("wallet_account_id"),
        F.trim("full_name").alias("full_name"),
        norm_phone("phone").alias("phone"),
        clean_email("email").alias("email"),
        F.expr("try_cast(dob AS DATE)").alias("dob"),
        F.upper(F.trim("kyc_level")).alias("kyc_level"),
        F.initcap(F.trim("city")).alias("city"),
        F.upper(F.trim("op")).alias("op"),
        F.expr("try_cast(updated_at AS TIMESTAMP)").alias("updated_at"),
        "ingested_at", "source_file",
    )


def clean_bank_customers(bronze: DataFrame) -> DataFrame:
    return bronze.select(
        F.upper(F.trim("cif_id")).alias("cif_id"),
        F.initcap(F.lower(F.concat_ws(" ", F.trim("first_name"), F.trim("middle_name"), F.trim("last_name")))).alias("full_name"),
        norm_phone("mobile_no").alias("phone"),
        clean_email("email").alias("email"),
        F.expr("try_cast(dob AS DATE)").alias("dob"),
        digits("citizenship_no").alias("citizenship_no"),
        F.initcap(F.trim("address_city")).alias("city"),
        F.trim("branch_code").alias("branch_code"),
        F.upper(F.trim("op")).alias("op"),
        F.expr("try_cast(updated_at AS TIMESTAMP)").alias("updated_at"),
        "ingested_at", "source_file",
    )


def clean_kyc_records(bronze: DataFrame) -> DataFrame:
    return bronze.select(
        F.upper(F.trim("kyc_ref")).alias("kyc_ref"),
        F.trim("name_on_document").alias("name_on_document"),
        norm_phone("phone").alias("phone"),
        digits("citizenship_no").alias("citizenship_no"),
        F.expr("try_to_date(dob, 'dd/MM/yyyy')").alias("dob"),
        F.initcap(F.trim("district")).alias("district"),
        F.nullif(F.upper(F.trim("linked_wallet_account_id")), F.lit("")).alias("linked_wallet_account_id"),
        F.trim("agent_id").alias("agent_id"),
        F.expr("try_cast(verified_at AS TIMESTAMP)").alias("verified_at"),
        "ingested_at", "source_file",
    )


def clean_bank_links(bronze: DataFrame) -> DataFrame:
    return bronze.select(
        F.upper(F.trim("link_id")).alias("link_id"),
        F.upper(F.trim("wallet_account_id")).alias("wallet_account_id"),
        F.upper(F.trim("cif_id")).alias("cif_id"),
        F.trim("bank_account_no").alias("bank_account_no"),
        F.upper(F.trim("link_status")).alias("link_status"),
        F.expr("try_cast(updated_at AS TIMESTAMP)").alias("updated_at"),
        "ingested_at", "source_file",
    )


# Columns that must NOT open a new SCD2 version when they are the only thing that changed.
AUDIT_COLUMNS = ["updated_at", "ingested_at", "source_file"]

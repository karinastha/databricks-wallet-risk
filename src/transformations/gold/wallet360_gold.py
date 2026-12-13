"""
GOLD: point-in-time fact, velocity features, fraud flags and the daily risk report.

All gold datasets are materialized views over silver, so a late event or a corrected identity link
updates the past days it belongs to on the next refresh. Logic lives in src/wallet360/features.py.

Two speeds, on purpose:
  * materialized views (system of record): recomputed, so late data always lands on the right day
  * wallet_velocity_live (streaming table): watermark + windows, bounded state, drops events > 2h late

Inputs written by the identity-resolution job task (not by a pipeline):
  silver.person_xref, silver.person_master, silver.risk_rule_config

Personal data: fact_wallet_txn.wallet_phone and person_risk_profile.phone / citizenship_no carry a column MASK
(wallet360/governance.py). Their declared schemas are derived from the same feature code at definition time.
"""
from pyspark import pipelines as dp

from wallet360 import features, governance, silver
from wallet360.config import rule_config_from_rows

SILVER = f"{spark.conf.get('catalog')}.{spark.conf.get('silver_schema')}"
BRONZE = f"{spark.conf.get('catalog')}.{spark.conf.get('bronze_schema')}"


def silver_table(name: str):
    return spark.read.table(f"{SILVER}.{name}")


# Schemas with masks, derived (never executed) from the silver inputs: the declared schema cannot drift from the code.
_FACT_SHAPE = features.build_fact(silver_table("wallet_txn"), silver_table("dim_wallet_customer"),
                                  silver_table("person_xref"))
_FLAGS_SHAPE = spark.createDataFrame([], "rule_id string, risk_date date, person_id string")
FACT_SCHEMA = governance.ddl_with_masks(_FACT_SHAPE.schema, SILVER)
PROFILE_SCHEMA = governance.ddl_with_masks(
    features.person_risk_profile(silver_table("person_master"), _FACT_SHAPE, _FLAGS_SHAPE).schema, SILVER)


def rule_config() -> dict:
    """Thresholds from silver.risk_rule_config (owned by the risk team), on top of the code defaults."""
    return rule_config_from_rows([r.asDict() for r in silver_table("risk_rule_config").collect()])


@dp.materialized_view(
    name="fact_wallet_txn",
    comment="One row per transaction with the wallet version valid at transaction time (SCD2 point-in-time) "
            "and the resolved person on both sides. risk_date is the Nepal calendar day. wallet_phone is masked.",
    cluster_by=["risk_date", "person_key"],
    schema=FACT_SCHEMA,
)
def fact_wallet_txn():
    return features.build_fact(silver_table("wallet_txn"), silver_table("dim_wallet_customer"),
                               silver_table("person_xref"))


@dp.materialized_view(
    name="customer_velocity",
    comment="Point-in-time velocity features per successful outgoing transaction: wallet 1h/24h/30d and person 24h "
            "across all linked wallets. Windows look only backwards (no leakage).",
)
def customer_velocity():
    return features.customer_velocity(spark.read.table("fact_wallet_txn"))


@dp.materialized_view(
    name="risk_flags",
    comment="One row per fraud rule hit (R01-R07) with evidence. Thresholds come from silver.risk_rule_config.",
)
def risk_flags():
    fact = spark.read.table("fact_wallet_txn")
    return features.risk_flags(
        fact, silver_table("refund_link"), silver_table("person_master"),
        features.phone_changes(silver_table("dim_wallet_customer")), silver_table("person_xref"), rule_config())


@dp.materialized_view(
    name="daily_risk_summary",
    comment="The daily risk report: per Nepal day and rule, flagged events/persons/amount against day totals, "
            "plus how many late transactions the day already includes and how many events were quarantined.",
)
def daily_risk_summary():
    return features.daily_risk_summary(spark.read.table("fact_wallet_txn"), spark.read.table("risk_flags"),
                                       silver_table("wallet_txn_quarantine"))


@dp.materialized_view(
    name="daily_flag_rate",
    comment="Daily EVENT flag rate (R05, a standing condition, excluded) vs the mean of the previous 7 days. "
            "is_jump = 1 when the rate jumps (thresholds in wallet360/config.py FLAG_RATE_ALERT). "
            "Read by the SQL alert 'flag rate jump' and the dashboard.",
)
def daily_flag_rate():
    return features.daily_flag_rate(spark.read.table("daily_risk_summary"))


@dp.materialized_view(
    name="person_risk_profile",
    comment="One row per resolved person: golden record, linked accounts, activity and the rules they hit. "
            "phone and citizenship_no are masked for users without an entry in silver.pii_entitlements.",
    schema=PROFILE_SCHEMA,
)
def person_risk_profile():
    return features.person_risk_profile(silver_table("person_master"), spark.read.table("fact_wallet_txn"),
                                        spark.read.table("risk_flags"))


@dp.materialized_view(
    name="dq_daily_summary",
    comment="Data-quality metrics by arrival day: quarantined events by primary reason and late transactions arrived.",
)
def dq_daily_summary():
    return features.dq_daily_summary(silver_table("wallet_txn_quarantine"), silver_table("wallet_txn"))


@dp.table(
    name="wallet_velocity_live",
    comment="Near-real-time P2P count per wallet per 1-hour event-time window (streaming, 2-hour watermark). "
            "Events later than the watermark are dropped HERE by design; the materialized views above still "
            "count them. Compare the two for late days to explain watermarks.",
)
def wallet_velocity_live():
    stream = spark.readStream.option("skipChangeCommits", "true").table(f"{BRONZE}.wallet_events")
    return features.live_p2p_velocity(silver.valid_events(silver.type_wallet_events(stream)))

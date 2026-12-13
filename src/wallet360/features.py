"""
Gold-layer logic: point-in-time fact table, velocity features, refund linking, the seven fraud rules and the
daily report. Pure DataFrame-in / DataFrame-out so the gold pipeline and the local tests share one implementation.

Every window looks only BACKWARDS from the transaction (RANGE BETWEEN n PRECEDING AND CURRENT ROW), so a feature
never uses information from the future (no leakage), and late events simply correct the day they belong to on
the next refresh.
"""
from __future__ import annotations

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

from wallet360.config import FLAG_RATE_ALERT, NEPAL_TZ, OUTGOING_TYPES, REFUND_GRACE_HOURS, RULE_SEVERITY

HOUR, DAY = 3600, 86400


# ----------------------------------------------------------------------------- building blocks
def wallet_person_map(xref: DataFrame) -> DataFrame:
    return xref.where("source_system = 'WALLET'").select(F.col("source_id").alias("wallet_account_id"), "person_id")


def phone_changes(dim_wallet_scd2: DataFrame) -> DataFrame:
    """Every time a wallet's phone number changed, from the SCD2 history (the first version is not a change)."""
    w = Window.partitionBy("wallet_account_id").orderBy("__START_AT")
    return (dim_wallet_scd2.withColumn("previous_phone", F.lag("phone").over(w))
            .where("previous_phone IS NOT NULL AND phone <> previous_phone")
            .select("wallet_account_id", F.col("__START_AT").alias("phone_changed_at"), "previous_phone",
                    F.col("phone").alias("new_phone")))


def refund_link(txn: DataFrame, grace_hours: int = REFUND_GRACE_HOURS) -> DataFrame:
    """
    Link each refund to its original payment. A refund without a parent is first PENDING_PARENT (the parent may
    just be late) and becomes ORPHAN only after the grace period. Measured against DATA time, not wall clock,
    so re-runs of the demo give the same answer.
    """
    as_of = txn.agg(F.max("event_ts").alias("as_of_ts"))
    r = txn.where("event_type = 'REFUND' AND status = 'SUCCESS'").alias("r")
    p = txn.where("event_type <> 'REFUND'").select("txn_id", "amount_paisa", "status", "event_ts").alias("p")
    status = (F.when(F.col("p.txn_id").isNotNull() & (F.col("r.amount_paisa") > F.col("p.amount_paisa")), "MATCHED_OVER_REFUND")
               .when(F.col("p.txn_id").isNotNull(), "MATCHED")
               .when(F.col("r.event_ts") > F.col("as_of_ts") - F.expr(f"INTERVAL {grace_hours} HOURS"), "PENDING_PARENT")
               .otherwise("ORPHAN"))
    return (r.join(p, F.col("r.original_txn_id") == F.col("p.txn_id"), "left").crossJoin(as_of)
             .select(F.col("r.txn_id").alias("refund_txn_id"), F.col("r.wallet_account_id"), F.col("r.original_txn_id"),
                     F.col("r.amount_paisa").alias("refund_paisa"), F.col("p.amount_paisa").alias("parent_paisa"),
                     F.col("r.event_ts").alias("refund_ts"), F.col("p.event_ts").alias("parent_ts"),
                     F.to_date(F.from_utc_timestamp(F.col("r.event_ts"), NEPAL_TZ)).alias("risk_date"),
                     status.alias("link_status"), "as_of_ts"))


def build_fact(txn: DataFrame, dim_wallet_scd2: DataFrame, xref: DataFrame) -> DataFrame:
    """
    One row per transaction (latest state), with the wallet attributes valid AT TRANSACTION TIME (SCD2
    point-in-time join) and the resolved person on both sides of a P2P transfer.
    """
    d = dim_wallet_scd2.select("wallet_account_id", F.col("phone").alias("wallet_phone"), "kyc_level",
                               F.col("__START_AT").alias("v_from"), F.col("__END_AT").alias("v_to"))
    wp = wallet_person_map(xref)
    t = txn.alias("t")
    pit = (t.join(d.alias("d"), (F.col("t.wallet_account_id") == F.col("d.wallet_account_id"))
                  & (F.col("t.event_ts") >= F.col("d.v_from"))
                  & (F.col("d.v_to").isNull() | (F.col("t.event_ts") < F.col("d.v_to"))), "left")
            .select("t.*", "d.wallet_phone", "d.kyc_level", F.col("d.v_from").alias("customer_version_from")))
    cp = wp.select(F.col("wallet_account_id").alias("counterparty_account_id"), F.col("person_id").alias("counterparty_person_id"))
    return (pit.join(wp, "wallet_account_id", "left").join(cp, "counterparty_account_id", "left")
            .withColumn("person_key", F.coalesce("person_id", F.concat(F.lit("UNRESOLVED:"), "wallet_account_id")))
            .withColumn("counterparty_person_key",
                        F.when(F.col("counterparty_account_id").isNotNull(),
                               F.coalesce("counterparty_person_id", F.concat(F.lit("UNRESOLVED:"), "counterparty_account_id"))))
            .withColumn("risk_date", F.to_date(F.from_utc_timestamp("event_ts", NEPAL_TZ)))
            .withColumn("is_success", F.col("status") == "SUCCESS")
            .withColumn("direction", F.when(F.col("event_type").isin(OUTGOING_TYPES), "OUT").otherwise("IN"))
            .withColumn("ts_sec", F.unix_timestamp("event_ts"))
            .withColumn("amount_npr", (F.col("amount_paisa") / 100).cast("decimal(18,2)"))
            .select("txn_id", "risk_date", "event_ts", "ts_sec", "event_type", "status", "is_success", "direction",
                    "wallet_account_id", "person_id", "person_key", "counterparty_account_id", "counterparty_person_id",
                    "counterparty_person_key", "merchant_id", "amount_paisa", "amount_npr", "kyc_level", "wallet_phone",
                    "customer_version_from", "device_id", "geo_city", "source_system", "channel", "original_txn_id",
                    "is_late", "arrival_date"))


def customer_velocity(fact: DataFrame) -> DataFrame:
    """Point-in-time features for every successful outgoing transaction (wallet level and person level)."""
    out = fact.where("is_success AND direction = 'OUT'")
    ww = lambda secs: Window.partitionBy("wallet_account_id").orderBy("ts_sec").rangeBetween(-(secs - 1), 0)
    pw = lambda secs: Window.partitionBy("person_key").orderBy("ts_sec").rangeBetween(-(secs - 1), 0)
    prior30 = Window.partitionBy("wallet_account_id").orderBy("ts_sec").rangeBetween(-30 * DAY, -1)
    return out.select(
        "txn_id", "risk_date", "event_ts", "wallet_account_id", "person_key", "event_type", "amount_npr",
        F.count("*").over(ww(HOUR)).alias("wallet_txn_count_1h"),
        F.sum("amount_npr").over(ww(DAY)).alias("wallet_amount_24h_npr"),
        F.size(F.collect_set("counterparty_account_id").over(ww(DAY))).alias("wallet_distinct_counterparties_24h"),
        F.size(F.collect_set("device_id").over(ww(DAY))).alias("wallet_distinct_devices_24h"),
        F.round(F.avg("amount_npr").over(prior30), 2).alias("wallet_avg_amount_prior_30d_npr"),
        F.sum("amount_npr").over(pw(DAY)).alias("person_amount_24h_npr"),
        F.size(F.collect_set("wallet_account_id").over(pw(DAY))).alias("person_wallets_used_24h"),
    )


def live_p2p_velocity(valid_events_stream: DataFrame, watermark: str = "2 hours") -> DataFrame:
    """
    Near-real-time path (streaming): successful P2P transfers per wallet per 1-hour event-time window.

    Unlike the gold materialized views, this keeps bounded state: the watermark says "wait at most 2 hours for
    late events". An event older than the watermark when it arrives is DROPPED here by design (and still
    counted by the daily materialized views, which are the system of record). dropDuplicatesWithinWatermark
    removes duplicate deliveries without keeping every key forever.
    """
    return (valid_events_stream.where("status = 'SUCCESS' AND event_type = 'P2P_TRANSFER'")
            .withWatermark("event_ts", watermark)
            .dropDuplicatesWithinWatermark(["txn_id"])
            .groupBy(F.window("event_ts", "1 hour").alias("window"), "wallet_account_id")
            .agg(F.count("*").alias("p2p_count"), F.sum("amount_paisa").alias("amount_paisa"))
            .select(F.col("window.start").alias("window_start"), F.col("window.end").alias("window_end"),
                    "wallet_account_id", "p2p_count", "amount_paisa"))


# ----------------------------------------------------------------------------- rules
FLAG_COLUMNS = ["rule_id", "risk_date", "person_id", "wallet_account_id", "txn_id", "amount_npr", "evidence"]


def _first_per(df: DataFrame, keys: list[str]) -> DataFrame:
    w = Window.partitionBy(*keys).orderBy("ts_sec", "txn_id")
    return df.withColumn("_rn", F.row_number().over(w)).where("_rn = 1").drop("_rn")


def _flags(df: DataFrame, rule: str, person_col="person_key", wallet_col="wallet_account_id", evidence=None) -> DataFrame:
    return df.select(
        F.lit(rule).alias("rule_id"), "risk_date", F.col(person_col).alias("person_id"),
        (F.col(wallet_col) if wallet_col else F.lit(None).cast("string")).alias("wallet_account_id"),
        (F.col("txn_id") if "txn_id" in df.columns else F.lit(None).cast("string")).alias("txn_id"),
        (F.col("amount_npr").cast("decimal(18,2)") if "amount_npr" in df.columns else F.lit(None).cast("decimal(18,2)")).alias("amount_npr"),
        evidence.alias("evidence"))


def rule_velocity_burst(fact: DataFrame, cfg: dict) -> DataFrame:
    thr = int(cfg["R01_VELOCITY_BURST"]["max_p2p_per_hour"])
    w = Window.partitionBy("wallet_account_id").orderBy("ts_sec").rangeBetween(-(HOUR - 1), 0)
    x = (fact.where("is_success AND event_type = 'P2P_TRANSFER' AND direction = 'OUT'")
         .withColumn("cnt_1h", F.count("*").over(w)).where(F.col("cnt_1h") >= thr))
    x = _first_per(x, ["wallet_account_id", "risk_date"])
    return _flags(x, "R01_VELOCITY_BURST", evidence=F.concat(F.lit("p2p_in_1h="), F.col("cnt_1h")))


def rule_sim_swap(fact: DataFrame, changes: DataFrame, cfg: dict) -> DataFrame:
    c = cfg["R02_SIM_SWAP"]
    p2p = fact.where("is_success AND event_type = 'P2P_TRANSFER'")
    first_paid = p2p.groupBy("person_key", "counterparty_account_id").agg(F.min("event_ts").alias("first_paid_ts"))
    big = p2p.where(F.col("amount_npr") >= F.lit(c["min_amount_npr"]))
    hrs = int(c["hours_after_change"])
    x = (big.join(changes, "wallet_account_id")
            .where((F.col("event_ts") >= F.col("phone_changed_at"))
                   & (F.col("event_ts") < F.col("phone_changed_at") + F.expr(f"INTERVAL {hrs} HOURS")))
            .join(first_paid, ["person_key", "counterparty_account_id"])
            .where(F.col("event_ts") == F.col("first_paid_ts")))  # first ever payment to this counterparty
    return _flags(x, "R02_SIM_SWAP", evidence=F.concat(
        F.lit("phone changed "), F.date_format("phone_changed_at", "yyyy-MM-dd HH:mm 'UTC'"),
        F.lit("; new counterparty "), F.col("counterparty_account_id"), F.lit("; device "), F.col("device_id")))


def rule_structuring(fact: DataFrame, cfg: dict) -> DataFrame:
    c = cfg["R03_STRUCTURING"]
    w = Window.partitionBy("person_key").orderBy("ts_sec").rangeBetween(-(DAY - 1), 0)
    band = fact.where("is_success AND direction = 'OUT'").where(
        (F.col("amount_npr") >= F.lit(c["band_low_npr"])) & (F.col("amount_npr") < F.lit(c["band_high_npr"])))
    x = band.withColumn("cnt_24h", F.count("*").over(w)).where(F.col("cnt_24h") >= int(c["min_count_24h"]))
    x = _first_per(x, ["person_key", "risk_date"])
    return _flags(x, "R03_STRUCTURING", wallet_col=None,
                  evidence=F.concat(F.lit("near-threshold transfers in 24h="), F.col("cnt_24h")))


def rule_refund_abuse(refunds: DataFrame, xref: DataFrame, cfg: dict) -> DataFrame:
    c = cfg["R04_REFUND_ABUSE"]
    wp = wallet_person_map(xref)
    bad = (refunds.where("link_status IN ('ORPHAN', 'MATCHED_OVER_REFUND')").join(wp, "wallet_account_id", "left")
           .withColumn("person_key", F.coalesce("person_id", F.concat(F.lit("UNRESOLVED:"), "wallet_account_id")))
           .withColumn("ts_sec", F.unix_timestamp("refund_ts"))
           .withColumn("amount_npr", (F.col("refund_paisa") / 100).cast("decimal(18,2)"))
           .withColumnRenamed("refund_txn_id", "txn_id"))
    w = Window.partitionBy("person_key").orderBy("ts_sec").rangeBetween(-(7 * DAY - 1), 0)
    x = (bad.withColumn("cnt_7d", F.count("*").over(w)).withColumn("sum_7d", F.sum("amount_npr").over(w))
            .where((F.col("cnt_7d") >= int(c["min_count_7d"])) & (F.col("sum_7d") >= F.lit(c["min_amount_7d_npr"]))))
    x = _first_per(x, ["person_key"])
    return _flags(x, "R04_REFUND_ABUSE", wallet_col=None, evidence=F.concat(
        F.lit("bad refunds 7d="), F.col("cnt_7d"), F.lit(", NPR "), F.col("sum_7d").cast("string")))


def rule_multi_account(master: DataFrame, fact: DataFrame, cfg: dict) -> DataFrame:
    n = int(cfg["R05_MULTI_ACCOUNT"]["min_wallets"])
    as_of = fact.agg(F.max("risk_date").alias("risk_date"))
    x = master.where(F.col("n_wallets") >= n).crossJoin(as_of).withColumn("person_key", F.col("person_id"))
    return _flags(x, "R05_MULTI_ACCOUNT", wallet_col=None, evidence=F.concat(
        F.lit("wallets="), F.col("n_wallets"), F.lit(" ["), F.array_join("wallet_ids", ","), F.lit("]")))


def rule_limit_splitting(fact: DataFrame, cfg: dict) -> DataFrame:
    c = cfg["R06_LIMIT_SPLITTING"]
    lim = F.when(F.col("kyc_level") == "FULL", F.lit(c["full_daily_limit_npr"])).otherwise(F.lit(c["min_daily_limit_npr"]))
    per_wallet = (fact.where("is_success AND direction = 'OUT'")
                  .groupBy("person_key", "risk_date", "wallet_account_id")
                  .agg(F.sum("amount_npr").alias("wallet_total"), F.max("kyc_level").alias("kyc_level"))
                  .withColumn("wallet_limit", lim))
    x = (per_wallet.groupBy("person_key", "risk_date")
         .agg(F.count("*").alias("wallets_used"), F.sum("wallet_total").alias("amount_npr"),
              F.max("wallet_limit").alias("max_limit"), F.max(F.col("wallet_total") - F.col("wallet_limit")).alias("max_over"))
         .where((F.col("wallets_used") >= 2) & (F.col("amount_npr") > F.col("max_limit")) & (F.col("max_over") <= 0)))
    return _flags(x, "R06_LIMIT_SPLITTING", wallet_col=None, evidence=F.concat(
        F.lit("wallets="), F.col("wallets_used"), F.lit(", person total NPR "), F.col("amount_npr").cast("string"),
        F.lit(" > limit "), F.col("max_limit").cast("string"), F.lit(", every wallet under its own limit")))


def rule_mule_fan_in(fact: DataFrame, cfg: dict) -> DataFrame:
    n = int(cfg["R07_MULE_FAN_IN"]["min_distinct_senders_24h"])
    inc = (fact.where("is_success AND event_type = 'P2P_TRANSFER' AND counterparty_person_key IS NOT NULL")
           .where(F.col("counterparty_person_key") != F.col("person_key")))
    w = Window.partitionBy("counterparty_person_key").orderBy("ts_sec").rangeBetween(-(DAY - 1), 0)
    x = inc.withColumn("senders_24h", F.size(F.collect_set("person_key").over(w))).where(F.col("senders_24h") >= n)
    x = _first_per(x, ["counterparty_person_key", "risk_date"])
    return _flags(x, "R07_MULE_FAN_IN", person_col="counterparty_person_key", wallet_col="counterparty_account_id",
                  evidence=F.concat(F.lit("distinct senders in 24h="), F.col("senders_24h")))


def risk_flags(fact: DataFrame, refunds: DataFrame, master: DataFrame, changes: DataFrame, xref: DataFrame,
               cfg: dict) -> DataFrame:
    parts = [rule_velocity_burst(fact, cfg), rule_sim_swap(fact, changes, cfg), rule_structuring(fact, cfg),
             rule_refund_abuse(refunds, xref, cfg), rule_multi_account(master, fact, cfg),
             rule_limit_splitting(fact, cfg), rule_mule_fan_in(fact, cfg)]
    out = parts[0]
    for p in parts[1:]:
        out = out.unionByName(p)
    sev = F.create_map(*[x for k, v in RULE_SEVERITY.items() for x in (F.lit(k), F.lit(v))])
    return out.withColumn("severity", sev[F.col("rule_id")])


# ----------------------------------------------------------------------------- reports
def daily_risk_summary(fact: DataFrame, flags: DataFrame, quarantine: DataFrame) -> DataFrame:
    day = (fact.where("is_success").groupBy("risk_date")
           .agg(F.count("*").alias("total_txns"), F.sum("amount_npr").alias("total_amount_npr"),
                F.sum(F.col("is_late").cast("int")).alias("late_txns_included"),
                F.countDistinct("person_key").alias("active_persons")))
    fl = (flags.groupBy("risk_date", "rule_id")
          .agg(F.count("*").alias("flagged_events"), F.countDistinct("person_id").alias("flagged_persons"),
               F.coalesce(F.sum("amount_npr"), F.lit(0)).cast("decimal(18,2)").alias("flagged_amount_npr")))
    q = quarantine.groupBy(F.col("arrival_date").alias("risk_date")).agg(F.count("*").alias("quarantined_events_arrived"))
    grid = day.select("risk_date", F.explode(F.array(*[F.lit(r) for r in RULE_SEVERITY])).alias("rule_id"))
    return (grid.join(fl, ["risk_date", "rule_id"], "left").join(day, "risk_date").join(q, "risk_date", "left")
            .fillna(0, ["flagged_events", "flagged_persons", "quarantined_events_arrived"])
            .withColumn("flagged_amount_npr", F.coalesce("flagged_amount_npr", F.lit(0).cast("decimal(18,2)")))
            .withColumn("flag_rate", F.round(F.col("flagged_events") / F.col("total_txns"), 5))
            .orderBy("risk_date", "rule_id"))


def dq_daily_summary(quarantine: DataFrame, txn: DataFrame) -> DataFrame:
    q = (quarantine.select("arrival_date", F.col("primary_reason").alias("metric"))
         .groupBy("arrival_date", "metric").agg(F.count("*").alias("value"))
         .withColumn("category", F.lit("QUARANTINE_REASON")))
    late = (txn.where("is_late").groupBy("arrival_date").agg(F.count("*").alias("value"))
            .withColumn("metric", F.lit("LATE_TXNS_ARRIVED")).withColumn("category", F.lit("LATENESS")))
    return q.unionByName(late).select("arrival_date", "category", "metric", "value")


def person_risk_profile(master: DataFrame, fact: DataFrame, flags: DataFrame) -> DataFrame:
    """One row per resolved person: golden record, 30-day activity across all linked wallets, rules hit, tier."""
    activity = (fact.where("is_success").groupBy(F.col("person_key").alias("person_id"))
                .agg(F.count("*").alias("txns_30d"), F.sum("amount_npr").alias("amount_30d_npr"),
                     F.max("event_ts").alias("last_txn_ts")))
    hits = (flags.groupBy("person_id")
            .agg(F.sort_array(F.collect_set("rule_id")).alias("rules_hit"), F.count("*").alias("flag_count"),
                 F.max("risk_date").alias("last_flag_date")))
    return (master.join(activity, "person_id", "left").join(hits, "person_id", "left")
            .withColumn("flag_count", F.coalesce("flag_count", F.lit(0).cast("bigint")))
            .withColumn("risk_tier", F.when(F.col("flag_count") >= 2, "HIGH").when(F.col("flag_count") == 1, "WATCH")
                        .otherwise("NORMAL")))


# Standing-condition rules: stamped on the as-of day, not events of that day, so excluded from the daily event rate.
STATE_RULES = ["R05_MULTI_ACCOUNT"]


def daily_flag_rate(summary: DataFrame, alert: dict = FLAG_RATE_ALERT) -> DataFrame:
    """
    Daily EVENT flag rate (state rules excluded) against the mean of the previous N days, and whether today is a
    jump: rate >= ratio x baseline AND rate - baseline >= min_delta, with a full baseline window and enough volume.
    One definition shared by the dashboard and the SQL alert (gold.daily_flag_rate).
    """
    n = int(alert["baseline_days"])
    day = (summary.groupBy("risk_date")
           .agg(F.sum(F.when(~F.col("rule_id").isin(STATE_RULES), F.col("flagged_events")).otherwise(0))
                 .cast("bigint").alias("event_flags"),
                F.max("total_txns").alias("total_txns")))
    prev = Window.orderBy("risk_date").rowsBetween(-n, -1)
    rated = (day.withColumn("flag_rate", (F.col("event_flags") / F.col("total_txns")).cast("double"))
             .withColumn("baseline_rate", F.avg("flag_rate").over(prev))
             .withColumn("baseline_days", F.count("*").over(prev)))
    jump = ((F.col("baseline_days") >= n) & (F.col("total_txns") >= int(alert["min_txns"]))
            & (F.col("flag_rate") >= F.lit(float(alert["ratio"])) * F.col("baseline_rate"))
            & (F.col("flag_rate") - F.col("baseline_rate") >= F.lit(float(alert["min_delta"]))))
    return (rated.withColumn("jump_ratio", F.round(F.col("flag_rate") / F.nullif(F.col("baseline_rate"), F.lit(0.0)), 2))
            .withColumn("is_jump", F.coalesce(jump, F.lit(False)).cast("int"))
            .select("risk_date", "event_flags", "total_txns", F.round("flag_rate", 5).alias("flag_rate"),
                    F.round("baseline_rate", 5).alias("baseline_rate"), "baseline_days", "jump_ratio", "is_jump"))

"""
End-to-end check of the shared logic against the planted ground truth (runs in ~2 minutes on a laptop).
On Databricks the same numbers are checked by src/notebooks/05_quality_checks.py.
"""
import csv
import os
import sys
from collections import defaultdict
from itertools import combinations

import pytest

import local_lakehouse as L

pytestmark = pytest.mark.e2e

# Streaming file sources call Hadoop's native Windows library. Without winutils.exe/hadoop.dll Spark's JVM
# dies and every later test fails, so skip this one there (it still runs on Linux/macOS and in CI).
_HADOOP_HOME = os.environ.get("HADOOP_HOME") or os.environ.get("hadoop.home.dir") or ""
_NO_WINUTILS = sys.platform == "win32" and not (
    os.path.isfile(os.path.join(_HADOOP_HOME, "bin", "winutils.exe"))
    and os.path.isfile(os.path.join(_HADOOP_HOME, "bin", "hadoop.dll")))


def _truth(data_dir, name):
    return list(csv.DictReader(open(os.path.join(data_dir, "_truth", name))))


@pytest.fixture(scope="module")
def run(spark, data_dir):
    s = L.silver_layer(L.bronze(spark, data_dir))
    idr = L.identity_layer(spark, s)
    g = L.gold_layer(s, idr)
    return {"s": s, "idr": idr, "g": g, "flags": g["flags"].collect()}


def _pairs(mapping):
    groups = defaultdict(list)
    for k, v in mapping.items():
        groups[v].append(k)
    return {p for ks in groups.values() for p in combinations(sorted(ks), 2)}


def _flagged_true_persons(flags, person_of, truth):
    p2t = defaultdict(set)
    for k, v in person_of.items():
        p2t[v].add(truth[k])
    got = defaultdict(set)
    for f in flags:
        for t in p2t.get(f["person_id"], set()):
            got[f["rule_id"]].add(t)
    return got


def test_one_cleaned_row_per_transaction(run, data_dir):
    import json
    summary = json.load(open(os.path.join(data_dir, "_truth", "summary.json")))
    txn = run["s"]["wallet_txn"]
    assert txn.count() == summary["transactions"]
    assert txn.groupBy("txn_id").count().where("count > 1").count() == 0


def test_out_of_order_status_keeps_final_state(run, data_dir):
    ooo = {d["txn_id"] for d in _truth(data_dir, "defects.csv") if d["defect"] == "D3_OUT_OF_ORDER"}
    rows = run["s"]["wallet_txn"].where(run["s"]["wallet_txn"].txn_id.isin(list(ooo))).select("status").collect()
    assert rows and all(r.status != "INITIATED" for r in rows)


def test_quarantine_matches_planted_defects(run, data_dir):
    expected = defaultdict(int)
    for d in _truth(data_dir, "defects.csv"):
        if d["expected"].startswith("quarantine:"):
            expected[d["expected"].split(": ")[1]] += 1
    got = {r["primary_reason"]: r["count"] for r in run["s"]["quarantine"].groupBy("primary_reason").count().collect()}
    assert got == dict(expected)


def test_refund_link_states(run):
    got = {r["link_status"]: r["count"] for r in run["s"]["refund_link"].groupBy("link_status").count().collect()}
    assert got["ORPHAN"] == 30 and got["MATCHED_OVER_REFUND"] == 10


def test_identity_resolution_quality(run, data_dir):
    truth = {r["source_key"]: r["true_person_id"] for r in _truth(data_dir, "person_truth.csv")}
    pred = run["idr"]["person_of"]
    t, p = _pairs({k: truth[k] for k in pred}), _pairs(pred)
    precision, recall = len(t & p) / len(p), len(t & p) / len(t)
    assert precision >= 0.99 and recall >= 0.99, (precision, recall)
    father = next(c["source_key"] for c in _truth(data_dir, "identity_cases.csv") if c["case"] == "WRONG_MATCH_DEMO")
    assert all(father in pair for pair in p - t), "the only wrong links should be the planted father/son case"


def test_family_shared_phone_is_never_auto_merged(run, data_dir):
    truth = {r["source_key"]: r["true_person_id"] for r in _truth(data_dir, "person_truth.csv")}
    pred = run["idr"]["person_of"]
    for c in _truth(data_dir, "identity_cases.csv"):
        if c["case"] == "FAMILY_SHARED_PHONE":
            partner_keys = [k for k, v in truth.items() if v == c["other_true_person_id"]]
            assert all(pred[c["source_key"]] != pred[k] for k in partner_keys)


def test_every_planted_fraud_is_caught_without_false_positives(run, data_dir):
    truth = {r["source_key"]: r["true_person_id"] for r in _truth(data_dir, "person_truth.csv")}
    got = _flagged_true_persons(run["flags"], run["idr"]["person_of"], truth)
    planted, allowed = defaultdict(set), defaultdict(set)
    for f in _truth(data_dir, "expected_flags.csv"):
        if f["planted_as"] == "FRAUD":
            planted[f["rule_id"]].add(f["true_person_id"])
        if f["planted_as"] == "FALSE_POSITIVE_UNTIL_REJECTED":
            allowed[f["rule_id"]].add(f["true_person_id"])
    father = next(r["true_person_id"] for r in _truth(data_dir, "persons.csv") if r["role"] == "WRONG_MATCH_FATHER")
    for rule, people in planted.items():
        assert people <= got[rule], (rule, people - got[rule])
        assert got[rule] - people <= allowed[rule] | ({father} if allowed[rule] else set()), (rule, got[rule] - people)


def test_rejecting_the_wrong_match_removes_the_false_flag(spark, run, data_dir):
    father_key = next(c["source_key"] for c in _truth(data_dir, "identity_cases.csv") if c["case"] == "WRONG_MATCH_DEMO")
    edges = run["idr"]["edges"].where(f"left_key = '{father_key}' OR right_key = '{father_key}'")
    decisions = edges.selectExpr("left_key", "right_key", "'NOT_SAME' AS decision")
    idr2 = L.identity_layer(spark, run["s"], decisions=decisions, previous=run["idr"]["person_of"])
    assert len({v for k, v in idr2["person_of"].items() if k == father_key}) == 1
    son_person = run["idr"]["person_of"][father_key]
    assert idr2["person_of"][father_key] != son_person
    flags = L.gold_layer(run["s"], idr2)["flags"].where("rule_id = 'R05_MULTI_ACCOUNT'").collect()
    assert son_person not in {f["person_id"] for f in flags}, "son keeps his person_id and loses the false flag"
    assert len(flags) == 6


def test_person_ids_survive_a_rerun(spark, run):
    again = L.identity_layer(spark, run["s"], previous=run["idr"]["person_of"])
    assert again["person_of"] == run["idr"]["person_of"]


def test_scd2_phone_change_demo(spark, data_dir):
    import json
    demo = json.load(open(os.path.join(data_dir, "_truth", "summary.json")))["demo_wallet_phone_change"]
    before = L.silver_layer(L.bronze(spark, data_dir, max_day=17))["dim_wallet_customer"].where(f"wallet_account_id = '{demo}'")
    after = L.silver_layer(L.bronze(spark, data_dir, max_day=18))["dim_wallet_customer"].where(f"wallet_account_id = '{demo}'")
    assert before.count() == 1
    rows = after.orderBy("__START_AT").collect()
    assert len(rows) == 2 and rows[0].phone != rows[1].phone and rows[0]["__END_AT"] == rows[1]["__START_AT"]


def test_noop_resend_does_not_open_a_version(run, data_dir):
    noop = [c["source_key"].split(":")[1] for c in _truth(data_dir, "identity_cases.csv") if c["case"] == "C_NOOP"]
    counts = run["s"]["dim_wallet_customer"].where(run["s"]["dim_wallet_customer"].wallet_account_id.isin(noop)) \
        .groupBy("wallet_account_id").count().collect()
    assert counts and all(r["count"] == 1 for r in counts)


def test_late_events_change_an_earlier_day(spark, data_dir):
    def day_total(max_day, day):
        s = L.silver_layer(L.bronze(spark, data_dir, max_day=max_day))
        return s["wallet_txn"].where(f"event_date_npt = DATE'{day}'").count()
    assert day_total(31, "2026-11-10") > day_total(10, "2026-11-10")


@pytest.mark.skipif(_NO_WINUTILS, reason="needs winutils.exe + hadoop.dll (set HADOOP_HOME) for Spark streaming on Windows")
def test_watermark_drops_very_late_events_in_the_live_view(spark, data_dir, tmp_path):
    """Two streaming runs (days 1-12, then the rest): events > 2h behind the watermark are not counted live."""
    import glob
    import shutil

    from pyspark.sql import functions as F
    from pyspark.sql.types import StringType, StructField, StructType

    from wallet360 import features, silver

    inc, out, chk = tmp_path / "incoming", tmp_path / "out", tmp_path / "chk"
    cols = ["event_id", "txn_id", "event_type", "status", "wallet_account_id", "counterparty_account_id", "merchant_id",
            "amount", "amount_unit", "source_system", "original_txn_id", "channel", "device_id", "geo_city", "event_ts",
            "idempotency_key", "merchant_category"]
    schema = StructType([StructField(c, StringType()) for c in cols])

    def release(days):
        for d in days:
            for f in glob.glob(f"{data_dir}/releases/day_{d:02d}/events/*/*.json"):
                dst = inc / os.path.basename(os.path.dirname(f))
                dst.mkdir(parents=True, exist_ok=True)
                shutil.copy(f, dst)

    def run():
        st = (spark.readStream.schema(schema).json(str(inc) + "/*/")
              .select("*", F.col("_metadata.file_path").alias("source_file"))
              .withColumn("ingested_at", F.current_timestamp()).withColumn("_rescued_data", F.lit(None).cast("string")))
        q = (features.live_p2p_velocity(silver.valid_events(silver.type_wallet_events(st)))
             .writeStream.format("parquet").option("path", str(out)).option("checkpointLocation", str(chk))
             .outputMode("append").trigger(availableNow=True).start())
        q.awaitTermination()

    release(range(1, 13))
    run()
    release(range(13, 32))
    run()
    live = spark.read.parquet(str(out))
    nov10 = lambda df, c: df.where(F.to_date(F.from_utc_timestamp(c, "Asia/Kathmandu")) == "2026-11-10")
    live_count = nov10(live, "window_start").agg(F.sum("p2p_count")).first()[0]
    s = L.silver_layer(L.bronze(spark, data_dir))
    batch_count = nov10(s["wallet_txn"].where("status = 'SUCCESS' AND event_type = 'P2P_TRANSFER'"), "event_ts").count()
    assert 0 < live_count < batch_count


# ----------------------------------------------------------------------------- rule_performance (gold)
def _performance(spark, data_dir, flags, xref):
    from wallet360 import evaluation
    rd = lambda n: spark.read.option("header", True).csv(os.path.join(data_dir, "_truth", n))
    return {r.rule_id: r for r in evaluation.rule_performance(flags, xref, rd("person_truth.csv"),
                                                              rd("expected_flags.csv")).collect()}


def test_rule_performance_table(spark, run, data_dir):
    perf = _performance(spark, data_dir, run["g"]["flags"], run["idr"]["xref"])
    assert len(perf) == 7
    for rule, r in perf.items():
        assert r.caught == r.planted > 0 and r.missed == 0 and r.recall == 1.0, rule
        # the only false positive: the planted father/son wrong match on R05, before the analyst rejects it
        assert r.false_positives == (1 if rule == "R05_MULTI_ACCOUNT" else 0), (rule, r.false_positives)
        assert r.false_positives <= r.expected_false_positives
    assert sum(r.planted for r in perf.values()) == 33
    assert perf["R05_MULTI_ACCOUNT"].precision < 1.0 and perf["R01_VELOCITY_BURST"].precision == 1.0


def test_rule_performance_after_the_analyst_rejects_the_wrong_match(spark, run, data_dir):
    father_key = next(c["source_key"] for c in _truth(data_dir, "identity_cases.csv") if c["case"] == "WRONG_MATCH_DEMO")
    edges = run["idr"]["edges"].where(f"left_key = '{father_key}' OR right_key = '{father_key}'")
    idr2 = L.identity_layer(spark, run["s"], decisions=edges.selectExpr("left_key", "right_key", "'NOT_SAME' AS decision"),
                            previous=run["idr"]["person_of"])
    perf = _performance(spark, data_dir, L.gold_layer(run["s"], idr2)["flags"], idr2["xref"])
    assert all(r.false_positives == 0 and r.caught == r.planted for r in perf.values())


# ----------------------------------------------------------------------------- hand-written MERGE vs AUTO CDC
def _merge_in_batches(s, order):
    from wallet360 import merge_cdc
    valid = s["valid"]
    days = sorted(r.arrival_date for r in valid.select("arrival_date").distinct().collect())
    batches = [days[i:i + 6] for i in range(0, len(days), 6)]          # ~6 arrival days per MERGE
    if order == "reverse":
        batches = batches[::-1]
    target = None
    for b in batches:
        latest = merge_cdc.latest_per_key(valid.where(valid.arrival_date.isin(b)))
        target = merge_cdc.apply_batch_local(target, latest).localCheckpoint(eager=True)
    return target, latest


@pytest.mark.parametrize("order", ["arrival", "reverse"])
def test_hand_written_merge_equals_auto_cdc(run, order):
    """Same table as AUTO CDC, whatever order the batches arrive in (the sequence guard does the work)."""
    auto_cdc = run["s"]["wallet_txn"]
    merged, _ = _merge_in_batches(run["s"], order)
    merged = merged.select(*auto_cdc.columns)
    assert merged.count() == auto_cdc.count()
    assert merged.exceptAll(auto_cdc).count() == 0 and auto_cdc.exceptAll(merged).count() == 0


def test_replaying_a_merge_batch_changes_nothing(run):
    """A rerun after a failure between the MERGE and the high-water-mark update must be harmless."""
    from wallet360 import merge_cdc
    merged, last = _merge_in_batches(run["s"], "arrival")
    again = merge_cdc.apply_batch_local(merged, last)
    assert again.exceptAll(merged).count() == 0 and merged.exceptAll(again).count() == 0


def test_merge_condition_direction(spark):
    """An older event arriving later must NOT overwrite a newer state."""
    from wallet360 import merge_cdc
    cols = "txn_id string, status string, event_ts timestamp, status_rank int, ingested_at timestamp, " \
           "source_file string, event_id string"
    newer = spark.createDataFrame([("T1", "SUCCESS", None, 2, None, "f2", "e2")], cols) \
        .selectExpr("txn_id", "status", "TIMESTAMP'2026-11-10 10:05:00' AS event_ts", "status_rank",
                    "TIMESTAMP'2026-11-10 11:00:00' AS ingested_at", "source_file", "event_id")
    older = newer.selectExpr("txn_id", "'INITIATED' AS status", "event_ts - INTERVAL 5 MINUTES AS event_ts",
                             "1 AS status_rank", "ingested_at + INTERVAL 1 DAY AS ingested_at", "'f9' AS source_file",
                             "'e1' AS event_id")
    assert merge_cdc.apply_batch_local(newer, older).first().status == "SUCCESS"
    assert merge_cdc.apply_batch_local(older, newer).first().status == "SUCCESS"


# ----------------------------------------------------------------------------- flag-rate alert + profile
def test_daily_flag_rate_for_the_alert(run):
    fr = run["g"]["flag_rate"]
    days = {r.risk_date: r for r in fr.collect()}
    assert len(days) == run["g"]["summary"].select("risk_date").distinct().count()
    first = min(days)
    assert days[first].baseline_days == 0 and days[first].is_jump == 0      # no baseline, never an alert
    summary = run["g"]["summary"]
    for d, r in days.items():                                               # R05 (a standing condition) excluded
        ev = summary.where(f"risk_date = DATE'{d}' AND rule_id <> 'R05_MULTI_ACCOUNT'").agg({"flagged_events": "sum"}).first()[0]
        assert r.event_flags == ev
        if r.is_jump:
            assert r.flag_rate >= 3 * r.baseline_rate and r.baseline_days == 7 and r.total_txns >= 100


def test_person_risk_profile_masked_schema(spark, run):
    from wallet360 import governance
    profile = run["g"]["profile"]
    ddl = governance.ddl_with_masks(profile.schema, "cat.silver")
    assert "`phone` string MASK cat.silver.mask_phone" in ddl and "`citizenship_no` string MASK" in ddl
    fact_ddl = governance.ddl_with_masks(run["g"]["fact"].schema, "cat.silver")
    assert "`wallet_phone` string MASK cat.silver.mask_phone" in fact_ddl
    assert profile.where("flag_count > 0").count() > 0

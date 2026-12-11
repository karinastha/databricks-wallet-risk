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

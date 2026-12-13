# Databricks notebook source
# MAGIC %md
# MAGIC # 04 · Quality checks (last task of the daily job)
# MAGIC
# MAGIC **Always:** invariants that must hold after every run (no duplicate transactions, every bronze transaction is
# MAGIC either in silver or in quarantine, every current source record has a person, only known rules fire).
# MAGIC
# MAGIC **When every day is released:** the pipeline is scored against the planted ground truth in
# MAGIC `staging/_truth` — quarantine counts per reason, identity precision/recall, and fraud recall per rule.
# MAGIC The job fails if a check fails, so a bad change can never silently ship a wrong risk report.
# MAGIC
# MAGIC **Every run:** the rules are scored against the truth into `gold.rule_performance` (latest) and
# MAGIC `gold.rule_performance_history` (one row per rule per run), so planted vs caught vs false positives is on
# MAGIC the dashboard. While days are still being released, `is_final = false` and recall is naturally below 1.

# COMMAND ----------

dbutils.widgets.text("catalog", "wallet360_dev", "Catalog")
dbutils.widgets.dropdown("fail_on_error", "true", ["true", "false"], "Fail the job on a failed check")
catalog = dbutils.widgets.get("catalog")
fail_on_error = dbutils.widgets.get("fail_on_error") == "true"
B, S, G = f"{catalog}.bronze", f"{catalog}.silver", f"{catalog}.gold"
truth_dir = f"/Volumes/{catalog}/landing/files/staging/_truth"

import json
import os
import sys
import uuid
from datetime import datetime, timezone

sys.path.append(os.path.abspath(".."))
from pyspark.sql import functions as F
from wallet360 import evaluation

results = []


def check(name, ok, detail=""):
    results.append((name, "PASS" if ok else "FAIL", str(detail)))


def one(sql):
    return spark.sql(sql).first()[0]

# COMMAND ----------

# --- invariants -------------------------------------------------------------------------------------------
dups = one(f"SELECT count(*) FROM (SELECT txn_id FROM {S}.wallet_txn GROUP BY txn_id HAVING count(*) > 1)")
check("no duplicate txn_id in silver.wallet_txn", dups == 0, f"{dups} duplicated")

silver_txns = one(f"SELECT count(*) FROM {S}.wallet_txn")
bronze_good = one(f"""
  SELECT count(DISTINCT upper(trim(txn_id))) FROM {B}.wallet_events
  WHERE txn_id IS NOT NULL AND upper(trim(txn_id)) NOT IN
        (SELECT txn_id FROM {S}.wallet_txn_quarantine WHERE txn_id IS NOT NULL)""")
check("every bronze transaction is in silver or quarantine", silver_txns == bronze_good,
      f"silver={silver_txns}, bronze not quarantined={bronze_good}")

unlinked = one(f"""
  SELECT count(*) FROM {S}.identity_records r LEFT ANTI JOIN {S}.person_xref x ON r.source_key = x.source_key""")
check("every current source record has a person_id", unlinked == 0, f"{unlinked} without person")

unknown_rules = one(f"SELECT count(*) FROM {G}.risk_flags WHERE rule_id NOT RLIKE '^R0[1-7]_'")
check("only known rules in risk_flags", unknown_rules == 0, unknown_rules)

neg = one(f"SELECT count(*) FROM {S}.wallet_txn WHERE amount_paisa <= 0 OR amount_paisa IS NULL")
check("all silver amounts positive integers (paisa)", neg == 0, neg)

# The hand-written MERGE twin (05_wallet_txn_merge) must equal the AUTO CDC table, row for row.
if spark.catalog.tableExists(f"{S}.wallet_txn_merge"):
    cols = ", ".join(f"`{c}`" for c in spark.table(f"{S}.wallet_txn").columns)
    only_cdc = one(f"SELECT count(*) FROM (SELECT {cols} FROM {S}.wallet_txn EXCEPT ALL SELECT {cols} FROM {S}.wallet_txn_merge)")
    only_merge = one(f"SELECT count(*) FROM (SELECT {cols} FROM {S}.wallet_txn_merge EXCEPT ALL SELECT {cols} FROM {S}.wallet_txn)")
    check("MERGE twin = AUTO CDC wallet_txn", only_cdc == 0 and only_merge == 0,
          f"only in AUTO CDC={only_cdc}, only in MERGE={only_merge}")

flag_rate_ok = one(f"SELECT count(*) FROM {G}.daily_flag_rate") == one(f"SELECT count(DISTINCT risk_date) FROM {G}.daily_risk_summary")
check("daily_flag_rate has one row per report day", flag_rate_ok)

# COMMAND ----------

# --- ground truth -----------------------------------------------------------------------------------------
released = one(f"SELECT count(*) FROM {catalog}.landing.release_log")
available = len([d for d in os.listdir(f"/Volumes/{catalog}/landing/files/staging/releases") if d.startswith("day_")])
is_final = released >= available
has_truth = os.path.exists(f"{truth_dir}/summary.json")
rd = lambda n: spark.read.option("header", True).csv(f"{truth_dir}/{n}")

if has_truth:
    # Score every run (partial runs too) and keep it in Databricks: gold.rule_performance(+_history)
    perf = (evaluation.rule_performance(spark.table(f"{G}.risk_flags"), spark.table(f"{S}.person_xref"),
                                        rd("person_truth.csv"), rd("expected_flags.csv"))
            .withColumn("run_id", F.lit(datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S") + "-" + uuid.uuid4().hex[:6]))
            .withColumn("evaluated_at", F.current_timestamp())
            .withColumn("days_released", F.lit(released)).withColumn("days_available", F.lit(available))
            .withColumn("is_final", F.lit(is_final)))
    perf.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{G}.rule_performance")
    perf = spark.table(f"{G}.rule_performance")   # read back: one evaluation, one run_id, for history and checks
    spark.sql(f"COMMENT ON TABLE {G}.rule_performance IS 'Fraud rules scored against the planted ground truth "
              f"(latest run): planted, caught, false positives, recall, precision. Written by 04_quality_checks.'")
    perf.write.mode("append").option("mergeSchema", "true").saveAsTable(f"{G}.rule_performance_history")
    display(perf)

if not is_final or not has_truth:
    print(f"Ground-truth checks skipped: {released}/{available} days released.")
else:
    summary = json.load(open(f"{truth_dir}/summary.json"))
    check("silver transactions = generated transactions", silver_txns == summary["transactions"],
          f"{silver_txns} vs {summary['transactions']}")

    rd("defects.csv").where("expected LIKE 'quarantine:%'") \
        .selectExpr("substring_index(expected, ': ', -1) AS reason").groupBy("reason").count() \
        .createOrReplaceTempView("t_q")
    q_diff = one(f"""
      SELECT count(*) FROM t_q FULL OUTER JOIN
        (SELECT primary_reason AS reason, count(*) AS count FROM {S}.wallet_txn_quarantine GROUP BY 1) p
      ON t_q.reason = p.reason WHERE NOT (t_q.count <=> p.count)""")
    check("quarantine counts per reason match planted defects", q_diff == 0, f"{q_diff} reasons differ")

    rd("person_truth.csv").createOrReplaceTempView("t_person")
    pairs = spark.sql(f"""
      WITH j AS (SELECT x.source_key, x.person_id, t.true_person_id FROM {S}.person_xref x
                 JOIN t_person t ON t.source_key = x.source_key)
      SELECT count_if(a.person_id = b.person_id AND a.true_person_id = b.true_person_id) AS tp,
             count_if(a.person_id = b.person_id) AS predicted, count_if(a.true_person_id = b.true_person_id) AS actual
      FROM j a JOIN j b ON a.source_key < b.source_key
      WHERE a.person_id = b.person_id OR a.true_person_id = b.true_person_id""").first()
    precision, recall = pairs.tp / max(pairs.predicted, 1), pairs.tp / max(pairs.actual, 1)
    check("identity precision >= 0.99", precision >= 0.99, f"{precision:.4f}")
    check("identity recall >= 0.99", recall >= 0.99, f"{recall:.4f}")

    for r in perf.collect():
        if r.planted:
            check(f"fraud recall {r.rule_id}", r.caught == r.planted, f"{r.caught}/{r.planted}")
        # the only tolerated false positive is the planted wrong match, until an analyst rejects it
        check(f"false positives {r.rule_id}", r.false_positives <= r.expected_false_positives,
              f"{r.false_positives} (tolerated {r.expected_false_positives})")

# COMMAND ----------

res = spark.createDataFrame(results, "check string, status string, detail string")
display(res)
failed = [r for r in results if r[1] == "FAIL"]
if failed and fail_on_error:
    raise AssertionError(f"{len(failed)} quality check(s) failed: " + "; ".join(f[0] for f in failed))

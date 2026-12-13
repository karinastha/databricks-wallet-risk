# Databricks notebook source
# MAGIC %md
# MAGIC # 99 · Reset for a fresh demo
# MAGIC
# MAGIC Empties the landing zone and the identity tables so you can replay the month from day 1.
# MAGIC Generated data in `staging/` is kept. After this notebook, run each pipeline once with **full refresh**
# MAGIC (`databricks bundle run wallet360_bronze --full-refresh-all`, then silver, then gold) or use the
# MAGIC "Full refresh all" button in the pipeline UI, then run the daily job again.

# COMMAND ----------

dbutils.widgets.text("catalog", "wallet360_dev", "Catalog")
dbutils.widgets.dropdown("keep_decisions", "false", ["false", "true"], "Keep analyst decisions")
catalog = dbutils.widgets.get("catalog")
keep_decisions = dbutils.widgets.get("keep_decisions") == "true"

import os
import shutil

incoming = f"/Volumes/{catalog}/landing/files/incoming"
shutil.rmtree(incoming, ignore_errors=True)
os.makedirs(incoming, exist_ok=True)
spark.sql(f"TRUNCATE TABLE {catalog}.landing.release_log")
for t in ["person_xref", "identity_run_log"] + ([] if keep_decisions else ["match_decisions"]):
    spark.sql(f"DELETE FROM {catalog}.silver.{t}")
for t in ["person_master", "match_candidates", "identity_records",
          "wallet_txn_merge", "wallet_txn_merge_state"]:   # the MERGE twin restarts from bronze with its state
    spark.sql(f"DROP TABLE IF EXISTS {catalog}.silver.{t}")
for t in ["rule_performance", "rule_performance_history"]:
    spark.sql(f"DROP TABLE IF EXISTS {catalog}.gold.{t}")
# Kept on purpose: silver.pii_entitlements (access is not demo state), gold.maintenance_benchmark (past measurements)
spark.sql(f"DROP VIEW IF EXISTS {catalog}.silver.match_review_queue")
print("Reset done. Now full-refresh the three pipelines, then run the daily job.")

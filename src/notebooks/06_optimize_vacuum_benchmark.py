# Databricks notebook source
# MAGIC %md
# MAGIC # 06 · OPTIMIZE and VACUUM with real numbers
# MAGIC
# MAGIC The small-file problem, measured on this project's data. A copy of `silver.wallet_txn`, multiplied to give
# MAGIC Spark some work, is written as **many tiny files**, the way frequent micro-batches leave a table. Then:
# MAGIC
# MAGIC | Stage | What happens | What is measured |
# MAGIC | --- | --- | --- |
# MAGIC | `1_fragmented` | N tiny files, no clustering | files, size, point-lookup and full-scan time, files holding one wallet's rows |
# MAGIC | `2_optimized` | `CLUSTER BY (wallet_account_id)` + `OPTIMIZE ... FULL` | same; old files still on storage (time travel works) |
# MAGIC | `3_vacuumed` | `VACUUM` with 0-hour retention on this throw-away table | files deleted; time travel to stage 1 now fails |
# MAGIC
# MAGIC Results are appended to `gold.maintenance_benchmark` (one row per stage per run) and shown on the dashboard's
# MAGIC "Table maintenance" page. Timings are the median of several runs, on serverless, so expect some noise:
# MAGIC compare the orders of magnitude, not the milliseconds. Run it from the `wallet360_maintenance_benchmark` job.

# COMMAND ----------

dbutils.widgets.text("catalog", "wallet360_dev", "Catalog")
dbutils.widgets.text("copies", "40", "Copies of wallet_txn (more rows = clearer timings)")
dbutils.widgets.text("files", "400", "Number of small files to start from")
dbutils.widgets.text("repeats", "5", "Timed runs per query (median)")
catalog = dbutils.widgets.get("catalog")
copies, n_files, repeats = (int(dbutils.widgets.get(k)) for k in ("copies", "files", "repeats"))
S, G = f"{catalog}.silver", f"{catalog}.gold"
BENCH, RESULTS = f"{G}.bench_wallet_txn", f"{G}.maintenance_benchmark"
LOOKUP_WALLET = "W000045"   # Sita Thapa, the SIM-swap demo wallet

import statistics
import time
import uuid
from datetime import datetime, timezone

from pyspark.sql import functions as F

run_id = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S") + "-" + uuid.uuid4().hex[:6]
try:  # disk cache would make repeated reads look faster than they are; serverless may not allow changing it
    spark.conf.set("spark.databricks.io.cache.enabled", "false")
except Exception as e:
    print(f"disk cache setting not changeable here ({type(e).__name__}); timings include caching")

# COMMAND ----------

# MAGIC %md ### Stage 1: write many small files (auto-compaction and optimized writes off for this table)

# COMMAND ----------

spark.sql(f"DROP TABLE IF EXISTS {BENCH}")
spark.sql(f"""
CREATE TABLE {BENCH} (
  txn_id STRING, wallet_account_id STRING, event_ts TIMESTAMP, event_date_npt DATE, event_type STRING,
  status STRING, amount_paisa BIGINT, counterparty_account_id STRING, device_id STRING, geo_city STRING)
COMMENT 'Throw-away copy of silver.wallet_txn for the OPTIMIZE / VACUUM benchmark (06_optimize_vacuum_benchmark)'
TBLPROPERTIES (delta.autoOptimize.optimizeWrite = false, delta.autoOptimize.autoCompact = false)
""")
src = spark.table(f"{S}.wallet_txn").select(
    "txn_id", "wallet_account_id", "event_ts", "event_date_npt", "event_type", "status", "amount_paisa",
    "counterparty_account_id", "device_id", "geo_city")
copies_df = spark.range(copies).withColumnRenamed("id", "copy")
data = (src.crossJoin(copies_df).withColumn("txn_id", F.concat_ws("-", "txn_id", F.col("copy").cast("string")))
        .drop("copy").repartition(n_files))   # random spread: every small file holds a bit of every wallet
data.write.mode("append").saveAsTable(BENCH)
v_fragmented = spark.sql(f"DESCRIBE HISTORY {BENCH} LIMIT 1").first().version

# COMMAND ----------

def timed(sql: str) -> float:
    """Median wall time in ms of `repeats` runs (first run discarded as warm-up)."""
    spark.sql(sql).collect()
    runs = []
    for _ in range(repeats):
        t0 = time.perf_counter()
        spark.sql(sql).collect()
        runs.append((time.perf_counter() - t0) * 1000)
    return round(statistics.median(runs), 1)


results = []


def measure(stage: str, order: int, note: str, files_removed=None):
    d = spark.sql(f"DESCRIBE DETAIL {BENCH}").first()
    holding = spark.sql(f"SELECT count(DISTINCT _metadata.file_path) FROM {BENCH} "
                        f"WHERE wallet_account_id = '{LOOKUP_WALLET}'").first()[0]
    row = dict(
        run_id=run_id, stage=stage, stage_order=order, rows=spark.table(BENCH).count(), num_files=d.numFiles,
        size_mb=round(d.sizeInBytes / 1024 / 1024, 2), files_holding_wallet=holding,
        lookup_ms_median=timed(f"SELECT count(*), sum(amount_paisa) FROM {BENCH} WHERE wallet_account_id = '{LOOKUP_WALLET}'"),
        scan_ms_median=timed(f"SELECT event_date_npt, count(*), sum(amount_paisa) FROM {BENCH} GROUP BY event_date_npt"),
        files_removed=files_removed, note=note)
    results.append(row)
    print(row)


measure("1_fragmented", 1, f"{copies} copies of silver.wallet_txn written as {n_files} files")

# COMMAND ----------

# MAGIC %md ### Stage 2: liquid clustering + OPTIMIZE (compaction and clustering in one command)

# COMMAND ----------

spark.sql(f"ALTER TABLE {BENCH} CLUSTER BY (wallet_account_id)")
t0 = time.perf_counter()
opt = spark.sql(f"OPTIMIZE {BENCH} FULL").first()   # FULL: also recluster rows written before CLUSTER BY
optimize_s = round(time.perf_counter() - t0, 1)
print(f"OPTIMIZE took {optimize_s}s:", opt.metrics if "metrics" in opt.asDict() else opt)
measure("2_optimized", 2, f"CLUSTER BY wallet_account_id + OPTIMIZE FULL in {optimize_s}s; old files kept for time travel")

# COMMAND ----------

# MAGIC %md ### Stage 3: VACUUM, and what it costs (time travel to before OPTIMIZE)

# COMMAND ----------

# 0-hour retention ONLY because this is a throw-away table: on a real table keep the 7-day default, or a
# concurrent reader and time travel can break.
spark.sql(f"ALTER TABLE {BENCH} SET TBLPROPERTIES (delta.deletedFileRetentionDuration = 'interval 0 hours', "
          f"delta.logRetentionDuration = 'interval 1 days')")
to_delete = spark.sql(f"VACUUM {BENCH} DRY RUN").count()
print(f"VACUUM DRY RUN: {to_delete} files would be deleted")
try:
    spark.sql(f"VACUUM {BENCH}")
    note = f"VACUUM removed the {to_delete} pre-OPTIMIZE files"
except Exception as e:   # some workspaces enforce a minimum retention
    note = f"VACUUM refused ({type(e).__name__}); DRY RUN found {to_delete} files"
try:
    spark.sql(f"SELECT count(*) FROM {BENCH} VERSION AS OF {v_fragmented}").collect()
    note += f"; time travel to v{v_fragmented} still works"
except Exception as e:
    note += f"; time travel to v{v_fragmented} now fails ({type(e).__name__})"
measure("3_vacuumed", 3, note, files_removed=to_delete)

# COMMAND ----------

RESULT_SCHEMA = ("run_id string, stage string, stage_order int, rows bigint, num_files bigint, size_mb double, "
                 "files_holding_wallet bigint, lookup_ms_median double, scan_ms_median double, files_removed bigint, "
                 "note string")
out = (spark.createDataFrame(results, RESULT_SCHEMA)
       .withColumn("run_at", F.current_timestamp())
       .select("run_id", "run_at", "stage", "stage_order", "rows", "num_files", "size_mb", "files_holding_wallet",
               "lookup_ms_median", "scan_ms_median", "files_removed", "note"))
out.write.mode("append").option("mergeSchema", "true").saveAsTable(RESULTS)
spark.sql(f"COMMENT ON TABLE {RESULTS} IS 'OPTIMIZE / VACUUM benchmark: files, size and query time per stage per run "
          f"(06_optimize_vacuum_benchmark)'")
display(spark.table(RESULTS).where(F.col("run_id") == run_id).orderBy("stage_order"))

# COMMAND ----------

dbutils.widgets.dropdown("keep_bench_table", "false", ["false", "true"], "Keep the benchmark table")
if dbutils.widgets.get("keep_bench_table") == "false":
    spark.sql(f"DROP TABLE IF EXISTS {BENCH}")

# Databricks notebook source
# MAGIC %md
# MAGIC # 05 · silver.wallet_txn by hand: MERGE next to AUTO CDC
# MAGIC
# MAGIC The silver pipeline builds `silver.wallet_txn` with **AUTO CDC** (8 declarative lines). This task builds the
# MAGIC same table a second way, `silver.wallet_txn_merge`, with a **hand-written MERGE**, so the two can be compared
# MAGIC side by side (`docs/decisions.md`, ADR-016). `04_quality_checks` fails the job if they ever differ.
# MAGIC
# MAGIC What has to be written by hand here, and is free with AUTO CDC:
# MAGIC
# MAGIC | Concern | AUTO CDC | This notebook |
# MAGIC | --- | --- | --- |
# MAGIC | Read only new bronze rows | streaming checkpoint, managed | high-water mark on `ingested_at` in `silver.wallet_txn_merge_state` |
# MAGIC | Several copies of a txn in one batch | handled | `latest_per_key` before the MERGE (MERGE fails on 2 source rows per target row) |
# MAGIC | Out-of-order events across batches | `sequence_by` | `WHEN MATCHED AND struct(s.seq...) > struct(t.seq...)` |
# MAGIC | Rerun after a failure | exactly-once | idempotent: the sequence guard makes a replayed batch a no-op |
# MAGIC | Deletes / SCD2 history | `apply_as_deletes`, `stored_as_scd_type=2` | more MERGE branches + `__START_AT/__END_AT` bookkeeping (not needed here) |

# COMMAND ----------

dbutils.widgets.text("catalog", "wallet360_dev", "Catalog")
catalog = dbutils.widgets.get("catalog")
B, S = f"{catalog}.bronze", f"{catalog}.silver"
TARGET, STATE = f"{S}.wallet_txn_merge", f"{S}.wallet_txn_merge_state"

import os
import sys
import time

sys.path.append(os.path.abspath(".."))
from pyspark.sql import functions as F
from wallet360 import merge_cdc, silver

# COMMAND ----------

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {STATE} (
  target STRING NOT NULL, processed_through TIMESTAMP, rows_read BIGINT, rows_merged BIGINT, updated_at TIMESTAMP
) COMMENT 'High-water mark of the hand-written MERGE into wallet_txn_merge (the checkpoint AUTO CDC keeps for you)'
""")
# Bounds as strings in the session time zone (exact round trip; no Python datetime conversion).
TS = "yyyy-MM-dd HH:mm:ss.SSSSSS"
target_exists = spark.catalog.tableExists(TARGET)
lo, hi = spark.sql(f"""
  SELECT date_format((SELECT max(processed_through) FROM {STATE} WHERE target = '{TARGET}'), '{TS}'),
         date_format((SELECT max(ingested_at) FROM {B}.wallet_events), '{TS}')""").first()
if not target_exists:
    lo = None  # first run, or the target was dropped by 99_reset: start from the beginning of bronze
print(f"high-water mark: {lo} -> new bronze rows up to {hi}")

# COMMAND ----------

if hi is None or (lo is not None and hi <= lo):
    dbutils.notebook.exit("No new bronze rows since the last run.")

# Snapshot the batch at `hi`, so rows landing during the MERGE wait for the next run.
lower = "TRUE" if lo is None else f"ingested_at > TIMESTAMP'{lo}'"
batch = spark.read.table(f"{B}.wallet_events").where(f"{lower} AND ingested_at <= TIMESTAMP'{hi}'")
latest = merge_cdc.latest_per_key(silver.valid_events(silver.type_wallet_events(batch)))

if not target_exists:
    latest.limit(0).write.saveAsTable(TARGET)
    spark.sql(f"ALTER TABLE {TARGET} CLUSTER BY (event_date_npt, wallet_account_id)")
    spark.sql(f"COMMENT ON TABLE {TARGET} IS 'silver.wallet_txn rebuilt with a hand-written MERGE (05_wallet_txn_merge). "
              f"Must equal the AUTO CDC table; compared in 04_quality_checks.'")

latest.createOrReplaceTempView("wallet_txn_batch")
t0 = time.perf_counter()
m = spark.sql(merge_cdc.merge_sql(TARGET, "wallet_txn_batch")).first().asDict()
print(f"MERGE in {time.perf_counter() - t0:.1f}s:", m)

# Only after a successful MERGE: move the mark. A failure before this line replays the batch, which is safe.
spark.sql(f"""
INSERT INTO {STATE}
VALUES ('{TARGET}', TIMESTAMP'{hi}', {batch.count()}, {int(m.get('num_affected_rows') or 0)}, current_timestamp())""")

# COMMAND ----------

# MAGIC %md ### Same answer as AUTO CDC?

# COMMAND ----------

cols = ", ".join(f"`{c}`" for c in spark.table(f"{S}.wallet_txn").columns)
diff = spark.sql(f"""
  SELECT 'only in AUTO CDC' AS side, count(*) AS n_rows FROM (SELECT {cols} FROM {S}.wallet_txn EXCEPT ALL SELECT {cols} FROM {TARGET})
  UNION ALL
  SELECT 'only in MERGE', count(*) FROM (SELECT {cols} FROM {TARGET} EXCEPT ALL SELECT {cols} FROM {S}.wallet_txn)""")
display(diff)
display(spark.table(STATE).orderBy(F.desc("updated_at")).limit(5))

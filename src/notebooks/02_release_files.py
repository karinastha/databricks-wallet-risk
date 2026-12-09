# Databricks notebook source
# MAGIC %md
# MAGIC # 02 · Release day-batches into the landing zone
# MAGIC
# MAGIC Simulates files arriving over time. Copies `staging/releases/day_NN/**` into `incoming/**` and records it
# MAGIC in `landing.release_log`. Auto Loader then picks up only the new files on the next pipeline update.
# MAGIC
# MAGIC `release` parameter:
# MAGIC * `next` (default): the next unreleased day — one run of the daily job = one day of arrivals
# MAGIC * `17`: every unreleased day up to and including day 17 (good starting point for the SCD2 demo)
# MAGIC * `all`: everything, including day 31 (the late catch-up batch)

# COMMAND ----------

dbutils.widgets.text("catalog", "wallet360_dev", "Catalog")
dbutils.widgets.text("release", "next", "Release (next | N | all)")
catalog = dbutils.widgets.get("catalog")
release = dbutils.widgets.get("release").strip().lower()

import os
import shutil
from datetime import datetime, timezone

base = f"/Volumes/{catalog}/landing/files"
staging, incoming = f"{base}/staging/releases", f"{base}/incoming"
if not os.path.isdir(staging):
    raise RuntimeError(f"No generated data in {staging}. Run 01_generate_data first.")

available = sorted(int(d.split("_")[1]) for d in os.listdir(staging) if d.startswith("day_"))
released = {r.day for r in spark.table(f"{catalog}.landing.release_log").select("day").collect()}
pending = [d for d in available if d not in released]

if release == "next":
    targets = pending[:1]
elif release == "all":
    targets = pending
else:
    targets = [d for d in pending if d <= int(release)]

# COMMAND ----------

log = []
for day in targets:
    src = f"{staging}/day_{day:02d}"
    n = 0
    for root, _, files in os.walk(src):
        dst_dir = os.path.join(incoming, os.path.relpath(root, src))
        os.makedirs(dst_dir, exist_ok=True)
        for f in files:
            dst = os.path.join(dst_dir, f)
            if not os.path.exists(dst):       # idempotent: a re-run never duplicates a file
                shutil.copyfile(os.path.join(root, f), dst)
                n += 1
    log.append((day, datetime.now(timezone.utc), n))
    print(f"released day_{day:02d}: {n} files")

if log:
    spark.createDataFrame(log, "day int, released_at timestamp, files int").write.mode("append") \
        .saveAsTable(f"{catalog}.landing.release_log")
else:
    print("Nothing to release: every generated day is already in incoming/.")

dbutils.jobs.taskValues.set(key="released_days", value=[d for d, _, _ in log])

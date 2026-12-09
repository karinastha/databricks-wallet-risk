# Databricks notebook source
# MAGIC %md
# MAGIC # 01 · Generate the synthetic dataset into the Volume
# MAGIC
# MAGIC Writes 31 day-batches (`staging/releases/day_01` ... `day_31`) and the ground truth (`staging/_truth`)
# MAGIC straight into `/Volumes/<catalog>/landing/files/staging`. Pure Python, about a second to run.
# MAGIC Nothing is ingested yet: `02_release_files` copies batches into `incoming/`, where Auto Loader reads them.
# MAGIC
# MAGIC Alternative: generate on your laptop (`python src/data_generator/generate.py --out data`) and upload with
# MAGIC `databricks fs cp -r data dbfs:/Volumes/<catalog>/landing/files/staging --overwrite`.

# COMMAND ----------

dbutils.widgets.text("catalog", "wallet360_dev", "Catalog")
dbutils.widgets.dropdown("overwrite", "false", ["false", "true"], "Overwrite existing data")
dbutils.widgets.text("seed", "42", "Random seed")
catalog = dbutils.widgets.get("catalog")
overwrite = dbutils.widgets.get("overwrite") == "true"
seed = int(dbutils.widgets.get("seed"))

import json
import os
import shutil
import sys

sys.path.append(os.path.abspath(".."))
from data_generator.generate import generate

# COMMAND ----------

out = f"/Volumes/{catalog}/landing/files/staging"
summary_path = f"{out}/_truth/summary.json"
if os.path.exists(summary_path) and not overwrite:
    print("Data already generated; set overwrite=true to regenerate.")
    summary = json.load(open(summary_path))
else:
    for sub in ["releases", "_truth"]:
        shutil.rmtree(f"{out}/{sub}", ignore_errors=True)
    summary = generate(out, seed=seed)
print(json.dumps(summary, indent=2))

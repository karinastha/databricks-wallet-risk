# Databricks notebook source
# MAGIC %md
# MAGIC # 00 · Setup Unity Catalog objects
# MAGIC
# MAGIC Creates everything the pipelines and jobs expect. Safe to re-run (idempotent).
# MAGIC
# MAGIC | Object | Purpose |
# MAGIC | --- | --- |
# MAGIC | `<catalog>` + schemas `landing`, `bronze`, `silver`, `gold` | one catalog per environment, one schema per layer |
# MAGIC | Volume `<catalog>.landing.files` | `staging/` = generated data, `incoming/` = what Auto Loader reads |
# MAGIC | `landing.release_log` | which day-batches have been released into `incoming/` |
# MAGIC | `silver.risk_rule_config` | fraud thresholds owned by the risk team (rules are data, not code) |
# MAGIC | `silver.match_decisions` | analyst SAME / NOT_SAME decisions for identity matches |
# MAGIC | `silver.person_xref` | source record -> person_id (MERGE target, change data feed on) |
# MAGIC | `silver.identity_run_log` | one row per identity-resolution run |
# MAGIC | `silver.pii_entitlements` + `mask_phone` / `mask_citizenship` | who may see raw phone / citizenship numbers (column masks) |
# MAGIC
# MAGIC **Free Edition:** if `CREATE CATALOG` is not allowed in your workspace, set the bundle variable
# MAGIC `catalog` to `workspace` (the catalog every Free Edition workspace already has).

# COMMAND ----------

dbutils.widgets.text("catalog", "wallet360_dev", "Catalog")
catalog = dbutils.widgets.get("catalog")

import os
import sys

sys.path.append(os.path.abspath(".."))  # makes src/wallet360 importable
from wallet360 import governance
from wallet360.config import DEFAULT_RULE_CONFIG

# COMMAND ----------

try:
    spark.sql(f"CREATE CATALOG IF NOT EXISTS {catalog}")
except Exception as e:  # Free Edition / missing privilege
    raise RuntimeError(
        f"Could not create catalog '{catalog}'. Use an existing catalog instead, e.g. set the bundle "
        f"variable catalog=workspace (databricks bundle deploy --var='catalog=workspace')."
    ) from e

for schema, comment in [("landing", "Raw files in a Volume, plus the release log"),
                        ("bronze", "Raw tables as received (Auto Loader)"),
                        ("silver", "Clean, deduplicated, SCD2 history, quarantine, identity resolution"),
                        ("gold", "Point-in-time fact, features, fraud flags, daily risk report")]:
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {catalog}.{schema} COMMENT '{comment}'")

spark.sql(f"CREATE VOLUME IF NOT EXISTS {catalog}.landing.files COMMENT 'staging/ = generated releases, incoming/ = landing zone read by Auto Loader'")
for d in ["staging", "incoming"]:
    os.makedirs(f"/Volumes/{catalog}/landing/files/{d}", exist_ok=True)

# COMMAND ----------

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {catalog}.landing.release_log (
  day INT, released_at TIMESTAMP, files INT
) COMMENT 'Day-batches copied from staging/ to incoming/ by 02_release_files'
""")

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {catalog}.silver.risk_rule_config (
  rule_id STRING NOT NULL, param STRING NOT NULL, value DOUBLE NOT NULL, owner STRING, updated_at TIMESTAMP
) COMMENT 'Fraud rule thresholds. Edit a value and refresh the gold pipeline; no code change needed.'
""")
rows = [(r, p, float(v)) for r, ps in DEFAULT_RULE_CONFIG.items() for p, v in ps.items()]
spark.createDataFrame(rows, "rule_id string, param string, value double").createOrReplaceTempView("rule_defaults")
spark.sql(f"""
MERGE INTO {catalog}.silver.risk_rule_config t
USING rule_defaults s ON t.rule_id = s.rule_id AND t.param = s.param
WHEN NOT MATCHED THEN INSERT (rule_id, param, value, owner, updated_at)
  VALUES (s.rule_id, s.param, s.value, 'risk-team', current_timestamp())
""")

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {catalog}.silver.match_decisions (
  left_key STRING NOT NULL, right_key STRING NOT NULL, decision STRING NOT NULL,
  decided_by STRING, decided_at TIMESTAMP, note STRING
) COMMENT 'Analyst decisions on identity matches. NOT_SAME removes a link, SAME forces one. Respected on every run.'
""")
try:
    spark.sql(f"ALTER TABLE {catalog}.silver.match_decisions ADD CONSTRAINT valid_decision CHECK (decision IN ('SAME', 'NOT_SAME'))")
except Exception:
    pass  # constraint already exists

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {catalog}.silver.person_xref (
  source_key STRING NOT NULL, source_system STRING, source_id STRING, person_id STRING NOT NULL,
  cluster_size INT, linked_by ARRAY<STRING>, previous_person_id STRING,
  first_seen_run_id STRING, last_changed_run_id STRING, updated_at TIMESTAMP
) COMMENT 'Crosswalk: every source record (WALLET/BANK/KYC) -> resolved person_id. Updated by MERGE.'
TBLPROPERTIES (delta.enableChangeDataFeed = true)
""")

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {catalog}.silver.identity_run_log (
  run_id STRING, run_at TIMESTAMP, source_records INT, persons INT, deterministic_edges INT,
  auto_matches INT, review_pairs_open INT, decisions_applied INT, xref_changes INT
) COMMENT 'One row per identity-resolution run'
""")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Personal data: entitlement table + column-mask functions
# MAGIC Free Edition has no groups, so "who may see raw phone and citizenship numbers" is a table. The mask functions
# MAGIC look `current_user()` up in it. The user running setup (= the pipeline and job owner) is entitled, because
# MAGIC identity matching and the SIM-swap rule need raw values. Masks are attached by the pipelines (table schema)
# MAGIC and by `03_identity_resolution` (ALTER TABLE ... SET MASK). Demo: `demo/08_pii_masking.sql`.

# COMMAND ----------

fs = f"{catalog}.silver"
for stmt in governance.setup_statements(fs):
    spark.sql(stmt)
try:
    spark.sql(governance.constraint_statement(fs))
except Exception:
    pass  # constraint already exists
spark.sql(governance.seed_owner_statement(fs))
display(spark.table(f"{fs}.pii_entitlements"))

# COMMAND ----------

display(spark.sql(f"SHOW TABLES IN {catalog}.silver"))

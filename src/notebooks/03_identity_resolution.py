# Databricks notebook source
# MAGIC %md
# MAGIC # 03 · Identity resolution (Customer 360 with no shared ID)
# MAGIC
# MAGIC Runs between the silver and gold pipelines. Reads the **current** versions of the three identity sources
# MAGIC and links them into one `person_id`:
# MAGIC
# MAGIC 1. Standardise: name tokens (order, case, punctuation and middle names ignored), 10-digit phone,
# MAGIC    lower-case email, digits-only citizenship number, DOB.
# MAGIC 2. Deterministic links the systems already assert: wallet<->bank link, KYC agent's wallet link.
# MAGIC 3. Blocking + scoring: only pairs sharing a phone, email, citizenship or name+DOB are compared;
# MAGIC    score >= 80 = AUTO, 50-79 = REVIEW (analyst queue), below = no match.
# MAGIC 4. Analyst decisions from `silver.match_decisions` (NOT_SAME removes a link, SAME forces one).
# MAGIC 5. Connected components -> clusters; person_id kept stable across runs.
# MAGIC 6. **MERGE** into `silver.person_xref` (only real changes are written; change data feed records them),
# MAGIC    overwrite `person_master` (survivorship), `match_candidates`, `identity_records`; append the run log.
# MAGIC 7. Re-attach the column masks on phone / citizenship_no of the overwritten tables (`silver.pii_entitlements`).

# COMMAND ----------

dbutils.widgets.text("catalog", "wallet360_dev", "Catalog")
catalog = dbutils.widgets.get("catalog")
S = f"{catalog}.silver"

import json
import os
import sys
import uuid
from datetime import datetime, timezone

sys.path.append(os.path.abspath(".."))
from pyspark.sql import functions as F
from wallet360 import governance, identity

run_id = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S") + "-" + uuid.uuid4().hex[:6]

# COMMAND ----------

wallet_current = spark.table(f"{S}.dim_wallet_customer").where("__END_AT IS NULL")
bank_current = spark.table(f"{S}.dim_bank_customer").where("__END_AT IS NULL")
kyc_current = spark.table(f"{S}.kyc_record")
links_current = spark.table(f"{S}.bank_link")
decisions = spark.table(f"{S}.match_decisions")
n_decisions = decisions.count()
previous = {r.source_key: r.person_id for r in spark.table(f"{S}.person_xref").select("source_key", "person_id").collect()}

out = identity.resolve(spark, wallet_current, bank_current, kyc_current, links_current,
                       decisions if n_decisions else None, previous or None)
print(json.dumps(out["stats"], indent=2))

# COMMAND ----------

# MAGIC %md ### MERGE the crosswalk: insert new records, update only records whose person changed, delete records that no longer exist

# COMMAND ----------

out["xref"].withColumn("run_id", F.lit(run_id)).createOrReplaceTempView("xref_new")
merge = spark.sql(f"""
MERGE INTO {S}.person_xref t
USING xref_new s
ON t.source_key = s.source_key
WHEN MATCHED AND t.person_id <> s.person_id THEN UPDATE SET
  previous_person_id = t.person_id, person_id = s.person_id, cluster_size = s.cluster_size,
  linked_by = s.linked_by, last_changed_run_id = s.run_id, updated_at = current_timestamp()
WHEN MATCHED AND (t.cluster_size <> s.cluster_size OR NOT (t.linked_by <=> s.linked_by)) THEN UPDATE SET
  cluster_size = s.cluster_size, linked_by = s.linked_by, last_changed_run_id = s.run_id, updated_at = current_timestamp()
WHEN NOT MATCHED THEN INSERT
  (source_key, source_system, source_id, person_id, cluster_size, linked_by, previous_person_id,
   first_seen_run_id, last_changed_run_id, updated_at)
  VALUES (s.source_key, s.source_system, s.source_id, s.person_id, s.cluster_size, s.linked_by, NULL,
          s.run_id, s.run_id, current_timestamp())
WHEN NOT MATCHED BY SOURCE THEN DELETE
""")
m = merge.first().asDict() if merge.columns else {}
print("MERGE result:", m)
xref_changes = int(sum(v for k, v in m.items() if k.startswith("num_") and k != "num_affected_rows" and v))

# COMMAND ----------

def overwrite(df, name, comment):
    """Replace the table, then (re)attach column masks on its personal-data columns."""
    table = f"{S}.{name}"
    if spark.catalog.tableExists(table):          # drop old masks first, so the overwrite never trips over them
        for c in governance.masked_columns(spark.table(table).schema):
            try:
                spark.sql(f"ALTER TABLE {table} ALTER COLUMN `{c}` DROP MASK")
            except Exception:
                pass  # no mask on this column yet
    df.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(table)
    spark.sql(f"COMMENT ON TABLE {table} IS '{comment}'")
    for stmt in governance.set_mask_statements(table, df.schema, S):
        spark.sql(stmt)


overwrite(out["records"].drop("name_tokens"), "identity_records",
          "Standardised source records used for matching (one per WALLET/BANK/KYC record)")
overwrite(out["candidates"].withColumn("run_id", F.lit(run_id)), "match_candidates",
          "Every compared pair with its score, evidence and band (AUTO / REVIEW / NO_MATCH)")
overwrite(out["master"], "person_master",
          "Golden record per person: survivorship KYC > BANK > WALLET for name/DOB/citizenship, latest for contact")

spark.sql(f"""
CREATE OR REPLACE VIEW {S}.match_review_queue
COMMENT 'Pairs scored 50-79 with no analyst decision yet. Decide by inserting into silver.match_decisions.'
AS SELECT c.left_key, l.display_name AS left_name, l.phone AS left_phone, l.email AS left_email, l.dob AS left_dob,
          c.right_key, r.display_name AS right_name, r.phone AS right_phone, r.email AS right_email, r.dob AS right_dob,
          c.score, c.evidence, x1.person_id AS left_person_id, x2.person_id AS right_person_id
FROM {S}.match_candidates c
JOIN {S}.identity_records l ON l.source_key = c.left_key
JOIN {S}.identity_records r ON r.source_key = c.right_key
LEFT JOIN {S}.person_xref x1 ON x1.source_key = c.left_key
LEFT JOIN {S}.person_xref x2 ON x2.source_key = c.right_key
LEFT ANTI JOIN {S}.match_decisions d
  ON least(d.left_key, d.right_key) = c.left_key AND greatest(d.left_key, d.right_key) = c.right_key
WHERE c.band = 'REVIEW'
ORDER BY c.score DESC
""")

# COMMAND ----------

st = out["stats"]
spark.createDataFrame([(run_id, datetime.now(timezone.utc), st["source_records"], st["persons"], st["deterministic_edges"],
                        st["auto_matches"], st["review_pairs_open"], n_decisions, xref_changes)],
                      spark.table(f"{S}.identity_run_log").schema).write.mode("append").saveAsTable(f"{S}.identity_run_log")
display(spark.table(f"{S}.identity_run_log").orderBy(F.desc("run_at")).limit(5))

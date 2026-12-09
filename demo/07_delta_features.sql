-- =====================================================================================
-- DEMO 7 · Delta Lake features from bootcamp Day 1, on this project's tables   (~2 min)
-- =====================================================================================
USE CATALOG wallet360_dev;

-- 1. Every change is a version in the transaction log
DESCRIBE HISTORY silver.person_xref;

-- 2. Time travel: the crosswalk as it was after the first identity run
SELECT count(*) AS records, count(DISTINCT person_id) AS persons FROM silver.person_xref VERSION AS OF 1;

-- 3. A mistake and the fix (uncomment to try): someone sets every threshold to 1 ...
-- UPDATE silver.risk_rule_config SET value = 1;
DESCRIBE HISTORY silver.risk_rule_config;
-- ... restore the version before the mistake (replace N with the version shown just before the UPDATE)
-- RESTORE TABLE silver.risk_rule_config TO VERSION AS OF N;

-- 4. Change data feed: what the last identity run changed
SELECT _change_type, count(*) FROM table_changes('silver.person_xref', 1) GROUP BY _change_type;

-- 5. Compaction and clustering
OPTIMIZE silver.person_xref;
DESCRIBE DETAIL silver.wallet_txn;   -- clusteringColumns: event_date_npt, wallet_account_id (liquid clustering)

-- 6. Constraint on analyst decisions: this INSERT fails (CHECK constraint valid_decision)
-- INSERT INTO silver.match_decisions VALUES ('A', 'B', 'MAYBE', current_user(), current_timestamp(), 'test');

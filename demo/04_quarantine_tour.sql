-- =====================================================================================
-- DEMO 4 · Quarantine: bad rows are routed, never silently dropped   (~2 min)
-- =====================================================================================
USE CATALOG wallet360_dev;

-- 1. What was rejected and why (primary reason; dq_failures keeps every failed rule)
SELECT primary_reason, count(*) AS events
FROM silver.wallet_txn_quarantine GROUP BY primary_reason ORDER BY events DESC;

-- 2. Paisa vs rupees: a row that declares PAISA but sends a decimal value -> UNIT_CONFLICT
SELECT event_id, source_system, amount_unit_resolved, amount_clean, dq_failures, source_file
FROM silver.wallet_txn_quarantine WHERE primary_reason = 'UNIT_CONFLICT' LIMIT 5;

-- 3. Follow one bad row back to the exact raw file and line
SELECT * FROM bronze.wallet_events
WHERE event_id = (SELECT event_id FROM silver.wallet_txn_quarantine WHERE primary_reason = 'UNIT_CONFLICT' LIMIT 1);

-- 4. Units that were accepted: three formats, one exact integer column
SELECT source_system, amount_unit_resolved, unit_inferred, count(*) AS txns, sum(amount_paisa) AS total_paisa
FROM silver.wallet_txn GROUP BY ALL ORDER BY source_system;

-- 5. Data-quality trend by arrival day (also in the pipeline UI's data-quality tab)
SELECT * FROM gold.dq_daily_summary ORDER BY arrival_date, category, metric;

-- 6. Bronze health check
SELECT * FROM bronze.bronze_load_summary;

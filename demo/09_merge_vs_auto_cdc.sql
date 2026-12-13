-- =====================================================================================
-- DEMO 9 · The same silver table built twice: AUTO CDC vs a hand-written MERGE   (~3 min)
-- =====================================================================================
-- silver.wallet_txn        <- silver pipeline, AUTO CDC (sequence_by struct, 8 declarative lines)
-- silver.wallet_txn_merge  <- job task 05_wallet_txn_merge, MERGE + high-water mark + in-batch dedup
-- Trade-off: docs/decisions.md ADR-016.
USE CATALOG workspace;

-- 1. Same row counts
SELECT (SELECT count(*) FROM silver.wallet_txn) AS auto_cdc_rows, (SELECT count(*) FROM silver.wallet_txn_merge) AS merge_rows;

-- 2. Same rows (both counts must be 0; 04_quality_checks compares EVERY column and fails the job otherwise)
WITH a AS (SELECT txn_id, status, event_ts, amount_paisa, wallet_account_id, counterparty_account_id, event_id,
                  ingested_at, is_late FROM silver.wallet_txn),
     m AS (SELECT txn_id, status, event_ts, amount_paisa, wallet_account_id, counterparty_account_id, event_id,
                  ingested_at, is_late FROM silver.wallet_txn_merge)
SELECT (SELECT count(*) FROM (SELECT * FROM a EXCEPT ALL SELECT * FROM m)) AS only_in_auto_cdc,
       (SELECT count(*) FROM (SELECT * FROM m EXCEPT ALL SELECT * FROM a)) AS only_in_merge;

-- 3. The state you own with MERGE (AUTO CDC keeps this checkpoint for you)
SELECT * FROM silver.wallet_txn_merge_state ORDER BY updated_at DESC;

-- 4. Out-of-order status events: both kept the final state, not the last-arrived one
SELECT a.txn_id, a.status AS auto_cdc_status, m.status AS merge_status, a.event_ts
FROM silver.wallet_txn a JOIN silver.wallet_txn_merge m USING (txn_id)
WHERE a.txn_id IN (SELECT txn_id FROM bronze.wallet_events GROUP BY txn_id HAVING count(DISTINCT status) > 1)
LIMIT 10;

-- 5. What each write did: AUTO CDC's MERGEs live in the pipeline; the hand-written ones in the table history
DESCRIBE HISTORY silver.wallet_txn_merge;

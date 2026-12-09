-- =====================================================================================
-- DEMO 5 · Late and duplicate events   (~2 min)
-- =====================================================================================
USE CATALOG wallet360_dev;

-- 1. Bronze keeps every copy; silver keeps one row per transaction
SELECT * FROM bronze.bronze_duplicate_events ORDER BY copies DESC LIMIT 5;
SELECT (SELECT count(*) FROM bronze.wallet_events) AS bronze_rows,
       (SELECT count(*) FROM silver.wallet_txn)    AS silver_txns,
       (SELECT count(*) FROM silver.wallet_txn_quarantine) AS quarantined;

-- 2. Out-of-order: SUCCESS arrived a day before INITIATED; silver still shows the final state
SELECT txn_id, status, event_ts, arrival_date FROM silver.wallet_txn
WHERE txn_id IN (SELECT txn_id FROM bronze.wallet_events GROUP BY txn_id
                 HAVING count(DISTINCT regexp_extract(source_file, 'arrival_date=([0-9-]+)', 1)) > 1)
LIMIT 5;

-- 3. Late arrivals by lag (event day in Nepal time vs arrival day)
SELECT datediff(arrival_date, event_date_npt) AS days_late, count(*) AS txns
FROM silver.wallet_txn GROUP BY 1 ORDER BY 1;

-- 4. A past day changes when late data arrives: snapshot it now ...
SELECT risk_date, max(total_txns) AS total_txns, max(late_txns_included) AS late_included
FROM gold.daily_risk_summary WHERE risk_date = '2026-11-10' GROUP BY risk_date;
-- ... run the daily job for more days, query again: total_txns and late_included go up for 10 Nov.
-- That is the point: gold is a materialized view over silver, so late events correct the day they belong to.

-- 5. Refunds whose original payment had not arrived yet
SELECT link_status, count(*) FROM silver.refund_link GROUP BY link_status;
-- PENDING_PARENT rows become MATCHED once the parent lands; after 72h of data time they become ORPHAN.

-- 6. Two speeds: the streaming live view (2-hour watermark) vs the daily materialized view, same day
SELECT
  (SELECT sum(p2p_count) FROM gold.wallet_velocity_live
    WHERE to_date(from_utc_timestamp(window_start, 'Asia/Kathmandu')) = '2026-11-10') AS live_p2p_10_nov,
  (SELECT count(*) FROM gold.fact_wallet_txn
    WHERE risk_date = '2026-11-10' AND event_type = 'P2P_TRANSFER' AND is_success) AS daily_p2p_10_nov;
-- After all days are released the live number is lower: events that arrived days late were behind the
-- watermark and were dropped from the stream on purpose. The daily report still has them.

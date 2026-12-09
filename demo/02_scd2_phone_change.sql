-- =====================================================================================
-- DEMO 2 · Change a customer's phone number, re-run, show both versions   (~3 min)
--
-- Setup: run the daily job with release = 17 (days 1-17 land). Then:
--   1. run the queries below  -> W000045 has ONE version
--   2. run the daily job again with release = next  (day 18 arrives: the phone change file)
--   3. run the queries again   -> TWO versions, and the SIM-swap flag fires the same afternoon
-- =====================================================================================
USE CATALOG wallet360_dev;

-- A. SCD2 history of Sita Thapa's wallet (current version: __END_AT IS NULL)
SELECT wallet_account_id, full_name, phone, kyc_level, __START_AT, __END_AT
FROM silver.dim_wallet_customer
WHERE wallet_account_id = 'W000045'
ORDER BY __START_AT;
-- After day 18: old phone valid until 2026-11-18 03:30 UTC (09:15 Nepal time), new phone from then on.

-- B. Point-in-time join: each transaction carries the phone that was valid WHEN it happened
SELECT txn_id, event_ts, event_type, amount_npr, wallet_phone, customer_version_from
FROM gold.fact_wallet_txn
WHERE wallet_account_id = 'W000045' AND risk_date BETWEEN '2026-11-16' AND '2026-11-19'
ORDER BY event_ts;

-- C. Why it matters: a large transfer to a NEW counterparty from a NEW device within 24h of a phone change
SELECT rule_id, risk_date, wallet_account_id, amount_npr, evidence
FROM gold.risk_flags WHERE rule_id = 'R02_SIM_SWAP' ORDER BY risk_date;

-- D. Re-sending the same customer row with only a new timestamp / phone FORMAT does NOT open a version
SELECT wallet_account_id, count(*) AS versions
FROM silver.dim_wallet_customer GROUP BY wallet_account_id HAVING count(*) > 1 ORDER BY versions DESC;

-- E. Out-of-order files: W000086's newer update arrived a day BEFORE the older one; history is still in event order
SELECT wallet_account_id, email, city, __START_AT, __END_AT
FROM silver.dim_wallet_customer WHERE wallet_account_id = 'W000086' ORDER BY __START_AT;

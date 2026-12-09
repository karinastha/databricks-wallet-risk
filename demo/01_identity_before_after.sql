-- =====================================================================================
-- DEMO 1 · One customer view from three systems with no shared ID   (~2 min)
-- Run in the SQL editor after the daily job has processed some days.
-- Change the catalog if you deployed with another one (e.g. workspace).
-- =====================================================================================
USE CATALOG wallet360_dev;

-- 1. Before matching: how many source records do we have per system?
SELECT source_system, count(*) AS records
FROM silver.identity_records GROUP BY source_system ORDER BY source_system;

-- 2. After matching: how many real people? (full month: ~1,055 records -> ~403 persons)
SELECT count(*) AS source_records, count(DISTINCT person_id) AS persons
FROM silver.person_xref;

-- 3. "Sita Thapa" vs "THAPA, SITA KUMARI": the same person in three systems, three name formats
SELECT r.source_system, r.source_id, r.raw_name, r.phone, r.dob, x.person_id, x.linked_by
FROM silver.identity_records r JOIN silver.person_xref x USING (source_key)
WHERE x.person_id = (SELECT person_id FROM silver.person_xref WHERE source_key = 'WALLET:W000045');

-- 4. The golden record (survivorship: KYC > BANK > WALLET for name/DOB, newest for contact details)
SELECT * FROM silver.person_master
WHERE person_id = (SELECT person_id FROM silver.person_xref WHERE source_key = 'WALLET:W000045');

-- 5. Why were two records linked? Every candidate pair keeps its evidence and score
SELECT left_key, right_key, score, band, evidence
FROM silver.match_candidates
WHERE 'WALLET:W000045' IN (left_key, right_key) OR 'BANK:CIF1000037' IN (left_key, right_key)
ORDER BY score DESC;

-- 6. The queue of unsure matches (score 50-79) waiting for an analyst
SELECT * FROM silver.match_review_queue;

-- 7. People with several wallets: only visible after linking
SELECT person_id, full_name, n_wallets, wallet_ids FROM silver.person_master
WHERE n_wallets >= 2 ORDER BY n_wallets DESC, person_id;

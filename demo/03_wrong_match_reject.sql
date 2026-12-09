-- =====================================================================================
-- DEMO 3 · "What if a match is wrong?"   (~2 min)
--
-- Hari Bahadur Shrestha (father, wallet W000164) shares the family phone and email with his son
-- Hari Prasad Shrestha. A MIN-KYC wallet has no date of birth, so nothing contradicts the match and it
-- is auto-linked. The son now looks like he has 3 wallets -> false R05_MULTI_ACCOUNT flag.
-- =====================================================================================
USE CATALOG wallet360_dev;

-- 1. The wrong cluster and its evidence
SELECT x.source_key, r.raw_name, r.phone, r.email, r.dob, x.person_id, x.linked_by
FROM silver.person_xref x JOIN silver.identity_records r USING (source_key)
WHERE x.person_id = (SELECT person_id FROM silver.person_xref WHERE source_key = 'WALLET:W000164');

SELECT left_key, right_key, score, evidence FROM silver.match_candidates
WHERE 'WALLET:W000164' IN (left_key, right_key);

-- 2. The false flag
SELECT * FROM gold.risk_flags WHERE rule_id = 'R05_MULTI_ACCOUNT' AND evidence LIKE '%W000164%';

-- 3. Analyst decision: W000164 is NOT the same person as any record it was linked to
INSERT INTO silver.match_decisions (left_key, right_key, decision, decided_by, decided_at, note)
SELECT left_key, right_key, 'NOT_SAME', current_user(), current_timestamp(),
       'Father and son share a family phone and email; different people (checked KYC documents)'
FROM silver.match_candidates
WHERE 'WALLET:W000164' IN (left_key, right_key) AND band = 'AUTO';

-- 4. Re-run: daily job with release = next (or just the identity_resolution and gold tasks with "Repair run").
--    Then:
SELECT source_key, person_id, previous_person_id, last_changed_run_id
FROM silver.person_xref WHERE source_key IN ('WALLET:W000162', 'WALLET:W000163', 'WALLET:W000164');
-- The son keeps his person_id; the father gets a new one; previous_person_id records the move.

SELECT * FROM gold.risk_flags WHERE rule_id = 'R05_MULTI_ACCOUNT' AND evidence LIKE '%W000164%';  -- now empty

-- 5. Audit trail: the change data feed on person_xref shows exactly what changed and when
SELECT _change_type, source_key, person_id, previous_person_id, _commit_version, _commit_timestamp
FROM table_changes('silver.person_xref', 1)
WHERE source_key = 'WALLET:W000164' ORDER BY _commit_version;

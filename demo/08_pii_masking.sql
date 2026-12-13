-- =====================================================================================
-- DEMO 8 · Hide personal data: column masks driven by an entitlement table   (~3 min)
-- =====================================================================================
-- Free Edition has no groups, so "who may see raw phone and citizenship numbers" is DATA:
-- silver.pii_entitlements. The mask functions look current_user() up there on every query.
-- You (the pipeline owner) are entitled by 00_setup, because identity matching needs raw values.
USE CATALOG workspace;

-- 1. Who is entitled, and to what
SELECT * FROM silver.pii_entitlements;
SELECT current_user() AS me, silver.has_pii_access('PHONE') AS can_see_phone,
       silver.has_pii_access('CITIZENSHIP') AS can_see_citizenship;

-- 2. Where the masks are attached (pipeline tables: in their schema; job tables: ALTER TABLE ... SET MASK)
SELECT table_schema, table_name, column_name, mask_name
FROM information_schema.column_masks
WHERE table_schema IN ('silver', 'gold') ORDER BY 1, 2, 3;

-- 3. As an entitled user: raw values
SELECT person_id, full_name, phone, citizenship_no FROM gold.person_risk_profile WHERE flag_count > 0 LIMIT 5;

-- 4. Revoke yourself for a minute (do NOT run the daily job while revoked: matching would see masked values)
DELETE FROM silver.pii_entitlements WHERE lower(principal) = lower(current_user());
SELECT person_id, full_name, phone, citizenship_no FROM gold.person_risk_profile WHERE flag_count > 0 LIMIT 5;
--    -> phone '*******567', citizenship 'XXXXXXXXX45'. Same in silver.dim_bank_customer, silver.kyc_record,
--       silver.person_master, the review queue and on the dashboard (published WITHOUT embedded credentials,
--       so every viewer's own entitlement applies).

-- 5. A narrower, time-limited grant: phone only, for one hour
INSERT INTO silver.pii_entitlements
VALUES (current_user(), 'PHONE', current_user(), current_timestamp(), current_timestamp() + INTERVAL 1 HOUR,
        'fraud investigation, ticket FR-123');
SELECT person_id, phone, citizenship_no FROM gold.person_risk_profile WHERE flag_count > 0 LIMIT 5;
--    -> phone visible, citizenship still masked

-- 6. Restore the owner entitlement (or re-run the setup job)
DELETE FROM silver.pii_entitlements WHERE lower(principal) = lower(current_user());
INSERT INTO silver.pii_entitlements
VALUES (current_user(), 'ALL', 'setup', current_timestamp(), NULL,
        'pipeline and job owner: identity matching and the SIM-swap rule compare raw phone and citizenship numbers');

-- 7. The CHECK constraint keeps the classes clean: this INSERT fails
-- INSERT INTO silver.pii_entitlements VALUES ('x@y.com', 'EVERYTHING', NULL, NULL, NULL, NULL);

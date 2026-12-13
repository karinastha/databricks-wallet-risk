-- =====================================================================================
-- DEMO 6 · The daily risk report and the score against planted ground truth   (~2 min)
-- =====================================================================================
USE CATALOG workspace;

-- 1. The report the risk team reads every morning
SELECT risk_date, rule_id, flagged_events, flagged_persons, flagged_amount_npr, total_txns, flag_rate,
       late_txns_included, quarantined_events_arrived
FROM gold.daily_risk_summary WHERE flagged_events > 0 ORDER BY risk_date, rule_id;

-- 2. Every flag with its evidence
SELECT rule_id, risk_date, person_id, wallet_account_id, amount_npr, severity, evidence
FROM gold.risk_flags ORDER BY rule_id, risk_date;

-- 3. Highest-risk people (golden record + rules hit)
SELECT person_id, full_name, n_wallets, kyc_level, txns_30d, amount_30d_npr, rules_hit, risk_tier
FROM gold.person_risk_profile WHERE flag_count > 0 ORDER BY flag_count DESC, amount_30d_npr DESC;

-- 4. Rules vs planted ground truth (the truth files are never read by the pipeline)
WITH truth_person AS (
  SELECT * FROM read_files('/Volumes/workspace/landing/files/staging/_truth/person_truth.csv', format => 'csv', header => true)),
expected AS (
  SELECT * FROM read_files('/Volumes/workspace/landing/files/staging/_truth/expected_flags.csv', format => 'csv', header => true)),
caught AS (
  SELECT DISTINCT f.rule_id, t.true_person_id FROM gold.risk_flags f
  JOIN silver.person_xref x ON x.person_id = f.person_id JOIN truth_person t ON t.source_key = x.source_key)
SELECT e.rule_id,
       count_if(e.planted_as = 'FRAUD') AS planted,
       count_if(e.planted_as = 'FRAUD' AND c.true_person_id IS NOT NULL) AS caught,
       count_if(e.planted_as = 'NEAR_MISS' AND c.true_person_id IS NOT NULL) AS near_misses_flagged
FROM expected e LEFT JOIN caught c ON c.rule_id = e.rule_id AND c.true_person_id = e.true_person_id
GROUP BY e.rule_id ORDER BY e.rule_id;

-- 4b. The same score, kept in Databricks by 04_quality_checks after every run (also on the dashboard)
SELECT rule_id, planted, caught, missed, false_positives, expected_false_positives, recall, precision,
       days_released, is_final
FROM gold.rule_performance ORDER BY rule_id;
SELECT evaluated_at, rule_id, caught, planted FROM gold.rule_performance_history ORDER BY evaluated_at, rule_id;

-- 4c. The flag-rate series the SQL alert watches ("flag rate jump", 07:30 Nepal time)
SELECT * FROM gold.daily_flag_rate ORDER BY risk_date;

-- 5. Tune a rule without code: thresholds are data owned by the risk team
SELECT * FROM silver.risk_rule_config ORDER BY rule_id, param;
-- UPDATE silver.risk_rule_config SET value = 8, updated_at = current_timestamp()
-- WHERE rule_id = 'R01_VELOCITY_BURST' AND param = 'max_p2p_per_hour';
-- then refresh the gold pipeline and compare: more velocity flags, including the planted near misses.

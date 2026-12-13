-- =====================================================================================
-- DEMO 10 · OPTIMIZE and VACUUM with real numbers   (~2 min)
-- =====================================================================================
-- Run first:  databricks bundle run wallet360_maintenance_benchmark
-- (06_optimize_vacuum_benchmark: N small files -> CLUSTER BY + OPTIMIZE FULL -> VACUUM, timed)
USE CATALOG workspace;

-- 1. Latest run: files, size, query time and data skipping per stage
SELECT stage, rows, num_files, size_mb, files_holding_wallet, lookup_ms_median, scan_ms_median, files_removed, note
FROM gold.maintenance_benchmark
WHERE run_id = (SELECT max_by(run_id, run_at) FROM gold.maintenance_benchmark)
ORDER BY stage_order;

-- 2. Speed-up per stage, relative to the fragmented table
WITH r AS (SELECT * FROM gold.maintenance_benchmark
           WHERE run_id = (SELECT max_by(run_id, run_at) FROM gold.maintenance_benchmark))
SELECT stage, num_files,
       round(first_value(num_files) OVER (ORDER BY stage_order) / num_files, 1) AS fewer_files_x,
       round(first_value(lookup_ms_median) OVER (ORDER BY stage_order) / lookup_ms_median, 1) AS lookup_speedup_x,
       round(first_value(scan_ms_median) OVER (ORDER BY stage_order) / scan_ms_median, 1) AS scan_speedup_x
FROM r ORDER BY stage_order;

-- 3. Every run so far (timings on serverless vary run to run; the file counts do not)
SELECT run_at, stage, num_files, lookup_ms_median, scan_ms_median FROM gold.maintenance_benchmark ORDER BY run_at, stage_order;

-- 4. On this project's real tables: when was each last compacted?
DESCRIBE HISTORY silver.wallet_txn;            -- look for OPTIMIZE (predictive optimization or manual)
DESCRIBE DETAIL silver.wallet_txn;             -- numFiles, sizeInBytes, clusteringColumns

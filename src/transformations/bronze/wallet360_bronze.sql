-- =====================================================================================================
-- BRONZE: raw files exactly as received, via Auto Loader (read_files in a streaming table).
--   * every column kept as STRING (inferColumnTypes => false): typing happens in silver, so a bad value
--     never breaks ingestion and can always be replayed
--   * duplicates, late files and bad rows are KEPT; expectations here only MEASURE (warn), never drop
--   * lineage columns: source_file, file_landed_at, ingested_at
-- Pipeline configuration supplies ${catalog}; files land in the UC Volume <catalog>.landing.files
-- =====================================================================================================

CREATE OR REFRESH STREAMING TABLE wallet_events (
  CONSTRAINT has_event_id    EXPECT (event_id IS NOT NULL),
  CONSTRAINT no_rescued_data EXPECT (_rescued_data IS NULL)
)
COMMENT 'Raw wallet events (JSON lines), as received: duplicates, late arrivals, mixed units and bad rows included'
CLUSTER BY (txn_id)
AS SELECT
  *,
  _metadata.file_path              AS source_file,
  _metadata.file_modification_time AS file_landed_at,
  current_timestamp()              AS ingested_at
FROM STREAM read_files(
  '/Volumes/${catalog}/landing/files/incoming/events/',
  format              => 'json',
  inferColumnTypes    => false,
  schemaEvolutionMode => 'addNewColumns',
  rescuedDataColumn   => '_rescued_data'
);

CREATE OR REFRESH STREAMING TABLE wallet_customers (
  CONSTRAINT has_wallet_id EXPECT (wallet_account_id IS NOT NULL)
)
COMMENT 'Raw wallet customer change rows (CDC: UPSERT / DELETE), one file per day'
AS SELECT *, _metadata.file_path AS source_file, current_timestamp() AS ingested_at
FROM STREAM read_files(
  '/Volumes/${catalog}/landing/files/incoming/wallet_customers/',
  format => 'csv', header => true, inferColumnTypes => false, rescuedDataColumn => '_rescued_data'
);

CREATE OR REFRESH STREAMING TABLE bank_customers (
  CONSTRAINT has_cif_id EXPECT (cif_id IS NOT NULL)
)
COMMENT 'Raw core-banking customer (CIF) extract and changes. No wallet id in this system.'
AS SELECT *, _metadata.file_path AS source_file, current_timestamp() AS ingested_at
FROM STREAM read_files(
  '/Volumes/${catalog}/landing/files/incoming/bank_customers/',
  format => 'csv', header => true, inferColumnTypes => false, rescuedDataColumn => '_rescued_data'
);

CREATE OR REFRESH STREAMING TABLE kyc_records (
  CONSTRAINT has_kyc_ref EXPECT (kyc_ref IS NOT NULL)
)
COMMENT 'Raw agent KYC records (JSON lines): name as on the citizenship document, sometimes a wallet link'
AS SELECT *, _metadata.file_path AS source_file, current_timestamp() AS ingested_at
FROM STREAM read_files(
  '/Volumes/${catalog}/landing/files/incoming/kyc_records/',
  format => 'json', inferColumnTypes => false, rescuedDataColumn => '_rescued_data'
);

CREATE OR REFRESH STREAMING TABLE bank_links (
  CONSTRAINT has_link_id EXPECT (link_id IS NOT NULL)
)
COMMENT 'Raw wallet-to-bank-account links (a wallet holder linking a bank account for top-up / cash-out)'
AS SELECT *, _metadata.file_path AS source_file, current_timestamp() AS ingested_at
FROM STREAM read_files(
  '/Volumes/${catalog}/landing/files/incoming/bank_links/',
  format => 'csv', header => true, inferColumnTypes => false, rescuedDataColumn => '_rescued_data'
);

CREATE OR REFRESH STREAMING TABLE merchants
COMMENT 'Raw merchant reference list'
AS SELECT *, _metadata.file_path AS source_file, current_timestamp() AS ingested_at
FROM STREAM read_files(
  '/Volumes/${catalog}/landing/files/incoming/merchants/',
  format => 'csv', header => true, inferColumnTypes => false, rescuedDataColumn => '_rescued_data'
);

-- Health check: rows, files and rescued rows per bronze table (recomputed on every update).
CREATE OR REFRESH MATERIALIZED VIEW bronze_load_summary
COMMENT 'Rows, files and rescued rows per bronze table'
AS
SELECT 'wallet_events' AS table_name, count(*) AS total_rows, count(DISTINCT source_file) AS files,
       count_if(_rescued_data IS NOT NULL) AS rescued_rows FROM wallet_events
UNION ALL SELECT 'wallet_customers', count(*), count(DISTINCT source_file), count_if(_rescued_data IS NOT NULL) FROM wallet_customers
UNION ALL SELECT 'bank_customers',   count(*), count(DISTINCT source_file), count_if(_rescued_data IS NOT NULL) FROM bank_customers
UNION ALL SELECT 'kyc_records',      count(*), count(DISTINCT source_file), count_if(_rescued_data IS NOT NULL) FROM kyc_records
UNION ALL SELECT 'bank_links',       count(*), count(DISTINCT source_file), count_if(_rescued_data IS NOT NULL) FROM bank_links;

-- Bronze keeps duplicates on purpose. This view shows which events arrived more than once (silver dedups).
CREATE OR REFRESH MATERIALIZED VIEW bronze_duplicate_events
COMMENT 'event_id values that arrived more than once, and in which files'
AS SELECT event_id, count(*) AS copies, collect_set(source_file) AS files
FROM wallet_events
WHERE event_id IS NOT NULL
GROUP BY event_id
HAVING count(*) > 1;

# Design decisions (ADR log)

**ADR-001 · Bronze keeps everything as STRING.** Typing in bronze makes a bad value break ingestion or vanish
into rescued data. Raw strings + lineage columns mean every silver bug can be replayed from bronze.

**ADR-002 · Money is BIGINT paisa.** Exact integer arithmetic; NPR DECIMAL is derived. Units come from a per-source
contract, never from the magnitude of the number.

**ADR-003 · Route, don't drop.** One typed view evaluates every rule once; failures go to quarantine with reason
codes. Expectations on that view are warn-level so the event log still reports pass/fail per rule.

**ADR-004 · Deduplicate by business key with AUTO CDC, not with a watermark.** Keyed upsert on `txn_id`,
sequenced by `struct(event_ts, status_rank, ingested_at, source_file, event_id)`, collapses exact duplicates,
retries and out-of-order statuses regardless of arrival order and keeps no unbounded state. The struct makes the
sequence unique per copy; AUTO CDC needs one distinct update per key per sequence value.

**ADR-005 · AUTO CDC over hand-written MERGE in pipelines.** It handles out-of-order rows (`sequence_by`),
deletes (`apply_as_deletes`) and SCD2 bookkeeping (`__START_AT`/`__END_AT`, `track_history_except_column_list`)
declaratively. MERGE is used where state and decisions matter: the identity crosswalk (ADR-007). The same table
is built both ways to show the difference (ADR-016).

**ADR-006 · Identity matching = deterministic links + scored evidence + human review.** Weights: citizenship 60,
phone 50, email 40, DOB 15, DOB conflict −40, name similarity up to 30 (−20 if under 0.5). AUTO ≥ 80,
REVIEW 50–79. Blocking on phone, email, citizenship and name+DOB keeps comparisons small; keys shared by more
than 50 records are ignored. Name comparison ignores order, case, punctuation and Nepali middle names
(Bahadur, Kumari, Prasad …).

**ADR-007 · Stable person IDs + MERGE + change data feed.** A cluster re-uses the previous ID held by most of its
members; on a split the larger part keeps it. MERGE writes only real changes (and deletes records that no longer
exist), so `table_changes()` on `person_xref` is the audit trail of who was linked to whom and when.

**ADR-008 · Clustering on the driver at this size.** ~1k records and edges: union-find in Python is simple and
correct on serverless (no caching, no GraphFrames on Free Edition). At bank scale: GraphFrames
`connectedComponents` or iterative label propagation in Spark.

**ADR-009 · Gold = materialized views (system of record) + one streaming table (live).** Recomputed views put
late events on the day they belong to with no special code. The live table shows the trade-off of watermarks:
bounded state and low latency, but events more than 2 hours late are dropped there by design.

**ADR-010 · Point-in-time correctness.** Features use backward-looking range windows only, and the customer
attributes come from the SCD2 version valid at transaction time. No feature can see the future.

**ADR-011 · Report day is the Nepal calendar day.** 02:00 NPT on 19 Nov is still 18 Nov in UTC; a fraud report
cut at UTC midnight would put it on the wrong day.

**ADR-012 · Refund without a parent = state, not error.** `PENDING_PARENT` for 72 hours of data time (the parent
may be late), then `ORPHAN`, which feeds R04. Data time, not wall clock, keeps demos reproducible.

**ADR-013 · Rules are data.** Thresholds live in `silver.risk_rule_config`, owned by the risk team. Changing one
needs a gold refresh, not a deployment.

**ADR-014 · Ground truth is planted and checked automatically.** The generator writes what it planted; pytest
locally and `04_quality_checks` on Databricks fail if recall drops or quarantine counts change.

**ADR-015 · Personal data is masked by an entitlement table, not by groups.** Phone and citizenship numbers carry
Unity Catalog column masks (`silver.mask_phone`, `silver.mask_citizenship`) on every silver and gold table that holds
them. Free Edition has no account console, so `is_account_group_member()` has nothing to check; the masks look
`current_user()` up in `silver.pii_entitlements` instead (principal, class PHONE / CITIZENSHIP / ALL, optional
expiry, reason). Granting or revoking is an INSERT or DELETE that is versioned and auditable like any Delta table;
with groups available, the same functions would test a group and the table would hold exceptions only.
Where the mask is attached follows who owns the table: pipeline tables declare it in their schema (a pipeline owns
its tables' definition, so `ALTER TABLE` would be overwritten), job tables get `ALTER TABLE ... SET MASK` after
each overwrite. The declared schemas are derived from the same cleaning/feature code (`governance.ddl_with_masks`)
and a test checks them against the deployed tables, so they cannot drift. The pipeline and job owner is entitled:
identity matching and the SIM-swap rule compare raw values. Masking keeps the last 3 phone / 2 citizenship digits,
enough for an analyst to tell records apart on a call, not enough to contact or impersonate anyone. The dashboard
is published without embedded credentials, so each viewer's own entitlement applies. Not covered: bronze keeps the
raw files (in a real workspace: schema-level grants to an engineers group only), and masks do not stop an entitled
user from copying data out.

**ADR-016 · AUTO CDC vs a hand-written MERGE, built side by side.** `silver.wallet_txn` (AUTO CDC, silver pipeline)
and `silver.wallet_txn_merge` (MERGE, job task `05_wallet_txn_merge`) read the same bronze rows with the same
cleaning code; `04_quality_checks` fails the job if they differ by a single row or column, and pytest proves the
MERGE gives the same table whatever order the batches arrive in.

| Concern | AUTO CDC | Hand-written MERGE |
| --- | --- | --- |
| Code | 8 declarative lines | ~40 lines + a state table |
| Which rows are new | streaming checkpoint, managed | own high-water mark on `ingested_at` (`wallet_txn_merge_state`) |
| Several copies of one key in a batch | handled | must dedup first, or MERGE fails ("multiple source rows matched") |
| Out-of-order across batches | `sequence_by` | `WHEN MATCHED AND struct(s.seq…) > struct(t.seq…)`; forget it and a late INITIATED overwrites SUCCESS |
| Ties on the sequence | must be unique (hence the struct) | `>` keeps the first one seen: silently order-dependent if not unique |
| Rerun after failure | exactly-once | idempotent only because of the sequence guard; state is written after the MERGE |
| Deletes / SCD2 | `apply_as_deletes`, `stored_as_scd_type=2` | extra branches, close-the-old-row + insert-the-new-row (two actions per key) |
| Schema evolution | follows the source | `UPDATE SET *` needs `mergeSchema`/auto-merge, or explicit column lists |
| Freedom | one target, fixed semantics | any condition, `NOT MATCHED BY SOURCE`, multi-table logic, custom audit columns |

Rule of thumb: AUTO CDC whenever the job is "apply a change feed to a table" (here: transactions, customers,
KYC, links). MERGE when the target holds state that is not a function of the input alone: analyst decisions,
stable IDs from the previous run, `NOT MATCHED BY SOURCE` deletes, change-only writes for an audit trail
(`person_xref`, ADR-007). The MERGE twin is kept as a regression test and a teaching aid, not as a second
source of truth: gold reads only the AUTO CDC table.

**ADR-017 · Rule quality lives in a table.** `04_quality_checks` scores every run against the planted truth into
`gold.rule_performance` (latest) and `gold.rule_performance_history`: planted, caught, missed, false positives (in
people, through `person_xref`, so a wrong identity link shows as a false positive on the merged person), the
tolerated false positive of the planted wrong match, near misses, recall and precision. The detection pipeline
still never reads the truth (ADR-014); evaluation is a separate task. The job fails on a missed fraud case or an
unexpected false positive once every day is released.

**ADR-018 · Alert on the event flag rate, with a ratio AND an absolute floor.** `gold.daily_flag_rate` compares
each day's flag rate with the mean of the previous 7 days; the SQL alert fires when the rate is >= 3x the baseline
AND >= 0.5 percentage points above it, on a day with >= 100 transactions. A ratio alone fires on noise when the
baseline is near zero; an absolute floor alone ignores a quiet baseline tripling. R05 multi-accounting is excluded:
it is a standing condition stamped on the latest day, so including it would page the team every morning. One
definition (a gold MV) feeds both the alert and the dashboard chart.

**ADR-019 · OPTIMIZE / VACUUM measured, not asserted.** `06_optimize_vacuum_benchmark` writes a multiplied copy of
`wallet_txn` as hundreds of small files (auto-compaction and optimized writes off for that table), then liquid
clustering + `OPTIMIZE FULL`, then `VACUUM`, and stores files, size, median lookup/scan time and "files holding the
looked-up wallet" per stage in `gold.maintenance_benchmark`. On the project's own tables, Unity Catalog managed
tables get predictive optimization; the benchmark shows why it matters. VACUUM uses 0-hour retention only on the
throw-away table: on real tables the 7-day default protects concurrent readers and time travel.

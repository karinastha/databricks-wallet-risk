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
declaratively. MERGE is used where state and decisions matter: the identity crosswalk (ADR-007).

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

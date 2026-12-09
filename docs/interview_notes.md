# Interview notes

## 30-second pitch

"I built a Databricks lakehouse that finds wallet fraud at the level of the real person, not the account.
Wallet, bank and KYC systems share no ID, so I resolve identities first: deterministic links, scored matches
and an analyst review queue, with stable person IDs maintained by MERGE. Then I compute point-in-time fraud
features on top. The feed is messy on purpose: duplicates, late and out-of-order events, paisa and rupees mixed,
refunds without an original. Auto Loader into bronze, Lakeflow pipelines with expectations, a quarantine and
AUTO CDC for silver and SCD2, materialized views and a watermarked stream for gold. I planted 33 fraud cases
across 7 rules and 14 kinds of data defects. Tests catch all of them, and two of the rules only work because
identities are linked."

## The two headline questions

**"Design daily fraud features for a bank. How do you handle late and duplicate events?"**
1. Event time vs arrival time: every event has `event_ts`; arrival comes from the landing folder. Features use
   event time; the report uses the Nepal calendar day.
2. Duplicates are a key problem, not a time problem: AUTO CDC upsert on `txn_id`, sequenced by event time then
   status, collapses exact duplicates, retries and out-of-order statuses. No watermark, no unbounded state.
3. Late data corrects history: gold features are materialized views, so a 3-day-late payment lands on its own
   day. The report says how many late transactions each day already includes.
4. Point-in-time: windows look only backwards; customer attributes come from the SCD2 version valid at
   transaction time.
5. Where latency matters, a watermarked stream (`wallet_velocity_live`): bounded state, but events more than
   2 hours late are dropped there by design. The daily view is the system of record. Two paths, each correct
   for its purpose.

**"How do you build one customer view without a common key? What if a match is wrong?"**
1. Standardise (name tokens without order/case/middle names, 10-digit phone, digits-only citizenship).
2. Trust the links systems already assert (bank link, KYC agent link).
3. Block, then score evidence; AUTO above 80, a review queue between 50 and 79.
4. Connected components, so A~B and B~C makes one person (multi-account fraudsters are linked only through
   their shared cash-out bank account).
5. Wrong match: an analyst records NOT_SAME; every rerun respects it; the larger part keeps its person_id; the
   change data feed on `person_xref` shows exactly what moved. Demo: the father/son case removes a false
   multi-account flag.

## Likely follow-ups

| Question | Answer from this build |
| --- | --- |
| Why AUTO CDC instead of MERGE? | Out-of-order handling via `sequence_by`, deletes and SCD2 bookkeeping, declaratively. I use MERGE where I need state and decisions: the identity crosswalk. |
| Why not `dropDuplicates` in the stream? | Without a watermark the state grows forever; with one, very late duplicates slip through. Keyed upsert has neither problem. I do use `dropDuplicatesWithinWatermark` in the live view, where bounded state is the point. |
| What if two events tie on the sequence? | AUTO CDC needs one distinct update per key per sequence value, so the sequence struct ends with ingested_at, source_file and event_id. |
| Paisa vs rupees? | A unit contract per source; BIGINT paisa; conflicts and unknown sources go to quarantine. Never guessed from the size of the number. |
| Is a refund without a parent bad data? | Not at first. It is PENDING_PARENT for 72h of data time, then ORPHAN, and orphans feed R04. |
| Drop, fail or quarantine? | Warn in bronze, quarantine rows with reasons in silver, fail the job only in the final quality checks. Nothing disappears silently. |
| How do you reprocess quarantined rows? | Bronze keeps everything: fix the rule, full-refresh silver, rows leave quarantine. |
| SCD2 vs time travel? | Time travel = table versions, expires with retention. SCD2 = when a business fact was true, kept forever, joinable. Demo 7 shows both. |
| What stops fake SCD2 versions? | Normalise before CDC (phone formats) and `track_history_except_column_list` for audit columns. |
| Why is identity resolution a job task? | It needs analyst decisions, the previous run's IDs and change-only writes: stateful steps. Pipelines stay declarative. |
| How would it scale? | GraphFrames connected components; blocking with hot-key limits already in place; liquid clustering; incremental MV refresh; bound gold recompute to the late-arrival window. |
| How do you know the rules work? | Planted ground truth, near misses for false positives, `04_quality_checks` fails the job if recall drops. Thresholds live in a table owned by the risk team. |
| Free Edition limits? | Serverless only, one active pipeline, 5 concurrent tasks, one small SQL warehouse: the job runs strictly in sequence and the dataset is sized for it. |

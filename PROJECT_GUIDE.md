# Wallet Risk 360: Complete Project Guide

A walkthrough of the whole repository: what the project is for, what every folder and file does, and how data
moves from a raw JSON line to a row in the daily fraud report.

> Companion docs already in the repo: `README.md` (quick start), `docs/architecture.md`, `docs/data_contract.md`,
> `docs/decisions.md` (ADR log), `docs/interview_notes.md`. This guide connects all of them and explains the code
> behind them.

---

## Table of contents

1. [What problem does this project solve?](#1-what-problem-does-this-project-solve)
2. [Big picture in one diagram](#2-big-picture-in-one-diagram)
3. [Repository map: every folder and file](#3-repository-map-every-folder-and-file)
4. [The synthetic data: what is generated and why](#4-the-synthetic-data-what-is-generated-and-why)
5. [End-to-end process, step by step](#5-end-to-end-process-step-by-step)
   - 5.0 Deployment (Asset Bundle)
   - 5.1 Setup job: Unity Catalog objects + data generation
   - 5.2 Release files: simulating daily arrival
   - 5.3 Bronze: raw ingestion with Auto Loader
   - 5.4 Silver: typing, quarantine, deduplication, SCD2
   - 5.5 Identity resolution: one person from three systems
   - 5.6 Gold: point-in-time facts, features, fraud rules, report
   - 5.7 Quality checks: scoring against ground truth
6. [The seven fraud rules in detail](#6-the-seven-fraud-rules-in-detail)
7. [Worked examples (following real records through the pipeline)](#7-worked-examples)
8. [Testing locally (how the tests imitate Databricks)](#8-testing-locally)
9. [CI/CD, environments and configuration](#9-cicd-environments-and-configuration)
10. [Demo scripts](#10-demo-scripts)
11. [Table catalogue (every table the project creates)](#11-table-catalogue)
12. [Key design decisions, in plain words](#12-key-design-decisions-in-plain-words)
13. [Small inconsistencies noticed during the review](#13-small-inconsistencies-noticed-during-the-review)
14. [Glossary](#14-glossary)

---

## 1. What problem does this project solve?

A Nepali digital-wallet company wants a **daily fraud-risk report**. Two things make this hard:

1. **Fraudsters spread activity across accounts.** One person may own 4 wallets (with burner SIMs), split
   transfers so every wallet stays under its daily limit, or receive money from many "mules" into several
   wallets. Looking at one wallet at a time, each account looks innocent. Fraud only becomes visible at the
   level of the **real person**.

2. **There is no common customer ID.** Three systems hold customer data, and none of them shares an ID with
   the others:

   | System | ID | How it writes a name | Phone format |
   | --- | --- | --- | --- |
   | Wallet app | `W000045` | `Sita Thapa`, `sita thapa`, `SITA THAPA`, `Seeta Thapa` | 5 formats (`984…`, `+977-984…`, `984-…`, `+977 984 …`, `977984…`) |
   | Core bank | `CIF1000037` | first / middle / last in 3 fields | `+977-984…` mostly |
   | Agent KYC | `KYC-000123` | `THAPA, SITA KUMARI` (as on the citizenship document) | `984 123 4567` |

   The only reliable links are (a) a "bank link" row when a wallet holder links a bank account, and (b) a KYC
   agent sometimes recording which wallet they verified.

So the project does two things in order:

- **Identity resolution** ("Customer 360"): decide which wallet, bank and KYC records belong to the same
  human, and give that human a stable `person_id`.
- **Fraud detection** ("Digital Wallet"): compute fraud features and 7 rules per person, across every account
  they control, and publish a daily report.

On top of that, the transaction feed is **deliberately messy**: duplicates, retries, late and out-of-order
events, amounts sent in paisa *or* rupees, malformed JSON, refunds without an original payment. A large part
of the code is about handling that correctly.

Everything runs on **Databricks Free Edition** (serverless only) and uses the standard Databricks building
blocks: Unity Catalog, Volumes, Auto Loader, Lakeflow Spark Declarative Pipelines (formerly DLT), expectations,
AUTO CDC (SCD1/SCD2), materialized views, streaming with watermarks, Delta MERGE / change data feed, Lakeflow
Jobs and Asset Bundles. All people and data are synthetic, and every planted problem is written to a
ground-truth folder so the pipeline can be **scored automatically**.

---

## 2. Big picture in one diagram

```mermaid
flowchart LR
  subgraph GEN["Synthetic data generator (pure Python)"]
    G[generate.py<br/>400 people, 1 month of events<br/>+ planted defects + planted fraud]
  end
  subgraph VOL["UC Volume  <catalog>.landing.files"]
    ST[staging/releases/day_01..31<br/>staging/_truth]
    IN[incoming/]
  end
  subgraph BR["Bronze pipeline"]
    B[6 streaming tables<br/>all STRING, nothing dropped]
  end
  subgraph SI["Silver pipeline"]
    S1[wallet_txn  SCD1<br/>wallet_txn_quarantine]
    S2[dim_wallet_customer SCD2<br/>dim_bank_customer SCD2<br/>kyc_record, bank_link, merchant]
    S3[refund_link MV]
  end
  subgraph ID["Identity job task (MERGE)"]
    X[person_xref<br/>person_master<br/>match_review_queue]
    D[(match_decisions<br/>analyst input)]
  end
  subgraph GO["Gold pipeline"]
    F[fact_wallet_txn<br/>customer_velocity<br/>risk_flags R01-R07<br/>daily_risk_summary<br/>person_risk_profile<br/>dq_daily_summary]
    L[wallet_velocity_live<br/>streaming, 2h watermark]
  end
  QC[04_quality_checks<br/>invariants + ground-truth score]

  G --> ST -->|02_release_files| IN -->|Auto Loader| B --> S1 & S2
  S1 --> S3
  S2 --> X
  D --> X
  S1 & S2 & S3 & X --> F
  B --> L
  F --> QC
  ST -. truth .-> QC
```

The **daily job** runs six tasks strictly in sequence:

```
release_files → bronze → silver → identity_resolution → gold → quality_checks
```

---

## 3. Repository map: every folder and file

```
wallet_risk_360/
├── databricks.yml                 Asset Bundle root: variables (catalog, schemas, env) + dev/prod targets
├── resources/                     Bundle resources (Databricks objects defined as YAML)
│   ├── wallet360_bronze.pipeline.yml
│   ├── wallet360_silver.pipeline.yml
│   ├── wallet360_gold.pipeline.yml
│   ├── wallet360_setup.job.yml    one-off job: 00_setup → 01_generate_data
│   └── wallet360_daily.job.yml    daily job: release → bronze → silver → identity → gold → checks
├── src/
│   ├── wallet360/                 SHARED LOGIC (imported by pipelines, notebooks AND tests)
│   │   ├── __init__.py            version string
│   │   ├── config.py              constants: unit contract, event types, match weights, rule thresholds
│   │   ├── silver.py              typing, unit/timestamp normalisation, DQ rules, phone/name cleaning
│   │   ├── identity.py            standardise → block → score → cluster → stable IDs → survivorship
│   │   └── features.py            point-in-time fact, velocity, refund link, rules R01–R07, reports
│   ├── transformations/           Pipeline source code (one folder per pipeline)
│   │   ├── bronze/wallet360_bronze.sql
│   │   ├── silver/wallet_txn.py   typed view → quarantine + AUTO CDC SCD1 wallet_txn
│   │   ├── silver/customers.py    AUTO CDC SCD2 dims, SCD1 kyc/bank_link/merchant
│   │   ├── silver/refund_link.py  materialized view
│   │   └── gold/wallet360_gold.py all gold MVs + the live streaming table
│   ├── notebooks/                 Job tasks (Databricks "notebook source" .py format)
│   │   ├── 00_setup.py            catalog, schemas, Volume, config/decision/xref tables
│   │   ├── 01_generate_data.py    runs the generator into the Volume
│   │   ├── 02_release_files.py    copies day_NN from staging/ to incoming/
│   │   ├── 03_identity_resolution.py  runs identity.resolve + MERGE into person_xref
│   │   ├── 04_quality_checks.py   invariants + ground-truth scoring; fails the job on regressions
│   │   └── 99_reset.py            wipe incoming/ and identity tables to replay from day 1
│   ├── data_generator/
│   │   ├── __init__.py
│   │   ├── generate.py            the synthetic world (≈900 lines, stdlib only, seeded)
│   │   └── names.py               Nepali first names, surnames, transliterations, cities, merchants
│   └── tests/                     pytest suite (32 tests), runs on a laptop with local PySpark
│       ├── conftest.py            session-wide Spark + one generated dataset
│       ├── local_lakehouse.py     local imitation of Auto Loader / AUTO CDC / the three layers
│       ├── test_end_to_end.py     full pipeline vs ground truth (13 tests)
│       ├── test_generator.py      determinism and coverage of the generator (4)
│       ├── test_identity_units.py union-find and stable IDs (4)
│       ├── test_normalisation.py  phones, names, units, timestamps, DQ rules (9)
│       └── test_no_hardcoded_catalogs.py  guard against literal catalog names (2)
├── data/                          The generated dataset, committed so reviewers can browse it
│   ├── releases/day_01 … day_31/  one folder per ARRIVAL day (day_31 = late catch-up on 1 Dec)
│   └── _truth/                    what was planted (never read by the pipeline)
├── demo/                          7 SQL scripts for the Databricks SQL editor
├── docs/                          architecture, data contract, ADR log, interview notes
├── .github/workflows/ci.yml       tests on every push; bundle validate/deploy when secrets exist
├── .vscode/                       recommended extensions, pytest config, notebook cell markers,
│                                  __builtins__.pyi (tells Pylance about spark/dbutils/display globals)
├── pyproject.toml                 package metadata; `uv sync` installs the project + dev group (pytest + pyspark)
├── pytest.ini                     testpaths = src/tests, `e2e` marker
└── .gitignore
```

### Why the code is split this way

The most important architectural choice is that **all business logic lives in `src/wallet360/`** as pure
"DataFrame in → DataFrame out" functions. They never read or write tables. That lets the same code run in
three places:

| Caller | How it gets the input DataFrames |
| --- | --- |
| Lakeflow pipelines (`src/transformations/*`) | `spark.readStream.table(...)` / `spark.read.table(...)` |
| Job notebooks (`src/notebooks/03_identity_resolution.py`) | `spark.table(...)` |
| Tests (`src/tests/local_lakehouse.py`) | reads the generated files directly with plain PySpark |

So the tests exercise the exact production logic, not a copy of it. The pipeline files are thin wrappers that
add Databricks-specific behaviour (streaming tables, expectations, AUTO CDC).

---

## 4. The synthetic data: what is generated and why

File: `src/data_generator/generate.py` (+ `names.py`). Pure standard library, seeded (`seed=42`), so the
same seed produces byte-identical data (tested by `test_generator_is_deterministic`).

### 4.1 Generation stages

`generate()` runs five stages on a `WalletDataGenerator`:

| Stage | Method | What it does |
| --- | --- | --- |
| 1 | `build_population()` | Creates 400 fictional people and assigns each a **role** (normal, fraudster type, near miss, tricky identity case). Creates their wallets, bank CIFs, KYC records and bank links, with realistic formatting noise. |
| 2 | `build_customer_changes()` | Creates customer-record updates: phone changes (SIM swap), KYC upgrades MIN→FULL, no-op re-sends, out-of-order updates, wallet closures, bank address changes. |
| 3 | `build_normal_activity()` | One month (1–30 Nov 2026) of normal transactions: Poisson number per wallet per day, P2P mostly to a friend list, merchant payments, top-ups, withdrawals, ~3% refunds. |
| 4 | `build_fraud()` | Plants fraud patterns for R01–R07 plus "near misses" just under each threshold. |
| 5 | `build_events()` | Turns each transaction into events (`INITIATED` + final status) and plants delivery defects: late, very late, out-of-order, retries, exact duplicates, refund-before-parent, over-refunds, then bad rows for quarantine. |
| — | `write()` | Writes everything grouped by **arrival date** into `releases/day_NN/…` and writes the ground truth to `_truth/`. Adds a new field `merchant_category` to events from day 10 (schema drift). |

### 4.2 Output volumes (seed 42, from `data/_truth/summary.json`)

| Item | Count |
| --- | --- |
| People | 400 |
| Wallets / bank CIFs / KYC records / bank links | 434 / 336 / 288 / 274 |
| Transactions | 10,433 |
| Event lines (incl. duplicates and bad lines) | 21,689 |
| Event period | 2026-11-01 → 2026-11-30, late catch-up arrives 2026-12-01 |

### 4.3 Folder layout of one day

```
data/releases/day_04/
├── events/arrival_date=2026-11-04/events_20261104.json   ← JSON lines, shuffled
├── wallet_customers/wallet_customers_20261104.csv        ← CDC rows (op = UPSERT/DELETE)
├── kyc_records/kyc_records_20261104.json
└── bank_links/bank_links_20261104.csv
```

Day 1 is a full extract of all existing customers, banks, KYC, links and merchants. Later days contain only
what arrived that day. The `arrival_date=` folder name is important: silver extracts the arrival date from the
file path, which is how lateness is measured.

### 4.4 Source formats (sample rows)

Wallet event (three source systems, three unit conventions, three timestamp styles):

```json
{"event_id":"EVe085c3d97afce2","txn_id":"TXN0000003602","event_type":"MERCHANT_PAYMENT","status":"SUCCESS",
 "wallet_account_id":"W000097","amount":20739,"amount_unit":"PAISA","source_system":"wallet_app_v2",
 "event_ts":"2026-11-12T18:36:17+05:45", ...}
{"event_id":"EV06a0f76ee59282","txn_id":"TXN0000003742","event_type":"TOPUP","status":"INITIATED",
 "amount":"1,000.00","amount_unit":"NPR","source_system":"partner_api","event_ts":"2026-11-12T09:19:58Z", ...}
```

| `source_system` | amount sent as | unit field | timestamp |
| --- | --- | --- | --- |
| `wallet_app_v2` | integer paisa `125050` | `PAISA` | `2026-11-12T21:30:05+05:45` |
| `partner_api` | rupee string `"1,250.50"` | `NPR` | `2026-11-12T15:45:05Z` |
| `legacy_ussd` | rupee number `1250.5` | *missing* | `2026-11-12 21:30:05` (naive = Nepal time) |

Customer sources:

```
wallet:  W000001,manisha gurung,9867412769,manisha.gurung134@outlook.com,1979-01-01,FULL,Biratnagar,UPSERT,2026-07-19T15:21:00Z
bank:    CIF1000001,Manisha,Kumari,Gurung,+977-9867412769,manisha.gurung134@outlook.com,1979-01-01,06-09-73-83519,Biratnagar,BR021,UPSERT,...
kyc:     {"kyc_ref":"KYC-000001","name_on_document":"BISTA, BIKASH BAHADUR","phone":"974 213 8181",
          "citizenship_no":"33016957795","dob":"27/01/1996","linked_wallet_account_id":null, ...}
link:    LNK000001,W000001,CIF1000001,06109888897104,ACTIVE,2026-07-19T17:21:00Z
```

Note: MIN-KYC wallets have **no date of birth** (that becomes important in the father/son wrong-match case).

### 4.5 Planted data defects (`_truth/defects.csv`)

| Code | Defect | Count | Expected handling |
| --- | --- | --- | --- |
| D1 | exact duplicate event re-sent next day | 613 | bronze keeps both, silver keeps one |
| D2 | retry: same txn, new `event_id` | 101 | one row in silver |
| D3 | out of order: `INITIATED` arrives a day after `SUCCESS` | 203 | final status wins |
| D4 | 1–3 days late | 509 | counted on its true day after rerun |
| D5 | > 7 days late (arrives 1 Dec) | 17 | `is_late = true` |
| D7 | `PAISA` with a decimal / unknown source with no unit | 20 / 20 | quarantine `UNIT_CONFLICT` / `UNKNOWN_UNIT` |
| D8 | orphan refund (original txn never exists) | 30 | `refund_link = ORPHAN` |
| D9 | refund arrives before its parent payment | 22 | `PENDING_PARENT` → `MATCHED` |
| D10 | refund larger than its parent | 10 | `MATCHED_OVER_REFUND` |
| D11 | null wallet / non-positive amount / future ts / unknown type / refund without ref | 12/12/10/12/8 | quarantine with matching reason |
| D12 | truncated JSON line | 15 | quarantine `PARSE_ERROR` |
| D13 | events before the customer record arrives | — | new registrations land the next day |
| D14 | new field `merchant_category` from day 10 | — | Auto Loader `addNewColumns` |

### 4.6 Planted identity cases (`_truth/identity_cases.csv`)

| Case | What it tests |
| --- | --- |
| `FAMILY_SHARED_PHONE` (4 pairs) | A spouse registers on the partner's phone. Same phone, **different** people: must not auto-merge. |
| `SAME_NAME_RAM` / `SAME_NAME_SUNITA` (3 each) | Three different "Ram Bahadur Thapa" and "Sunita Shrestha": same name must not merge them. |
| Transliteration | Sita/Seeta, Shrestha/Shresta, KC/K.C. … ~6% of wallet names. |
| `WRONG_MATCH_DEMO` | Father "Hari Bahadur Shrestha" and son "Hari Prasad Shrestha" share phone + email; father's MIN wallet has no DOB. Gets auto-merged (intentionally) to demo the analyst rejection flow. |
| `C_OOO` | Wallet W000086: the newer update arrives in an **earlier** file than the older one. |
| `C_NOOP` (20) | Same customer row re-sent with only a new timestamp and a different phone **format**: must not create an SCD2 version. |
| `KYC_UPGRADE` (30) | MIN → FULL, DOB collected at upgrade. |
| `CLOSED` (3) | Wallet deleted on 25 Nov. |

### 4.7 Planted fraud (`_truth/expected_flags.csv`)

| Rule | Planted FRAUD | Near misses (must **not** fire) |
| --- | --- | --- |
| R01 velocity burst | 6 people: 12–15 P2P in < 1 h | 5 people: 8 P2P in ~1 h |
| R02 SIM swap | 4 (incl. demo W000045 on 18 Nov) | 3 legit phone changes without a big transfer |
| R03 structuring | 4: 4–5 transfers of 90k–99,999 in a day | 3: only 3 such transfers |
| R04 refund abuse | 5: 4 orphan refunds in a week | 10 single orphan refunds |
| R05 multi-account | 6: 3–4 wallets linked only through one cash-out CIF | 8 people with 2 wallets; the father/son false positive |
| R06 limit splitting | 5: two MIN wallets each under 25k, together over | — |
| R07 mule fan-in | 3: 10–14 different senders in a day, then withdrawal | — |

### 4.8 Ground-truth files

| File | Contents |
| --- | --- |
| `person_truth.csv` | every `source_key` (e.g. `WALLET:W000001`) → true person `T0001` and role |
| `persons.csv` | the full fictional person (names, DOB, phone, citizenship, IDs of their records) |
| `expected_flags.csv` | planted rule hits: `FRAUD`, `NEAR_MISS`, `FALSE_POSITIVE_UNTIL_REJECTED` |
| `defects.csv` | each planted defect with its txn/event id and expected outcome |
| `identity_cases.csv` | the tricky identity cases above |
| `summary.json` | counts and IDs of the demo wallets |

---

## 5. End-to-end process, step by step

### 5.0 Deployment (Asset Bundle)

`databricks.yml` declares the bundle `wallet_risk_360`:

- **Variables:** `catalog` (default `wallet360_dev`), `bronze_schema`, `silver_schema`, `gold_schema`, `env`.
  Catalog names are never hard-coded in code; `test_no_hardcoded_catalogs.py` enforces this for `src/` and
  `resources/`.
- **Targets:** `dev` (development mode: resources prefixed `[dev <you>]`, schedules paused, catalog
  `wallet360_dev`) and `prod` (catalog `wallet360`). Free Edition has one workspace, so environments are
  separated by **catalog**.
- `sync.exclude: data/**` so the local dataset isn't uploaded; the setup job generates it in the workspace.

`resources/*.yml` define:

| Resource | Type | Key settings |
| --- | --- | --- |
| `wallet360_bronze` | pipeline | serverless, `root_path: ../src`, config `catalog`, source `transformations/bronze/**` |
| `wallet360_silver` | pipeline | config `catalog`, `bronze_schema`, source `transformations/silver/**` |
| `wallet360_gold` | pipeline | config `catalog`, `silver_schema`, `bronze_schema` (live table reads bronze), source `transformations/gold/**` |
| `wallet360_setup` | job | `setup_unity_catalog` → `generate_data` |
| `wallet360_daily_risk` | job | 6 sequential tasks, param `release` (`next`/`N`/`all`), cron 06:30 Asia/Kathmandu (paused) |

`root_path: ../src` puts `src/` on `sys.path` inside pipelines, which is why
`from wallet360 import silver` works in pipeline code.

Commands:

```bash
databricks bundle deploy                       # create/update pipelines and jobs
databricks bundle run wallet360_setup          # once
databricks bundle run wallet360_daily_risk --params release=17   # days 1-17
databricks bundle run wallet360_daily_risk     # next day
databricks bundle run wallet360_daily_risk --params release=all  # the rest, incl. day 31
```

### 5.1 Setup job: Unity Catalog objects + data generation

**`00_setup.py`** (idempotent):

1. `CREATE CATALOG IF NOT EXISTS <catalog>` (raises a helpful error suggesting `catalog=workspace` on Free
   Edition if not permitted).
2. Schemas `landing`, `bronze`, `silver`, `gold`.
3. Volume `<catalog>.landing.files` with folders `staging/` (generated data) and `incoming/` (landing zone).
4. Tables created up front, because they are **not** owned by any pipeline:
   - `landing.release_log` (which days have been released)
   - `silver.risk_rule_config`, seeded by MERGE from `DEFAULT_RULE_CONFIG` (only inserts missing rows, so
     edits made by the risk team survive re-runs)
   - `silver.match_decisions` with a `CHECK (decision IN ('SAME','NOT_SAME'))` constraint
   - `silver.person_xref` with **change data feed enabled**
   - `silver.identity_run_log`

**`01_generate_data.py`** imports `data_generator.generate` and writes the dataset straight into
`/Volumes/<catalog>/landing/files/staging` (skips if already present unless `overwrite=true`).

### 5.2 Release files: simulating daily arrival

**`02_release_files.py`** (task 1 of the daily job). Nothing is ingested until files are in `incoming/`.
This notebook:

1. Lists `staging/releases/day_*`, reads `landing.release_log` to see which days are already released.
2. Picks target days from the `release` parameter: `next` = one day, `17` = all pending days ≤ 17,
   `all` = everything.
3. Copies each day's folder tree into `incoming/` (skipping files that already exist, so re-runs are safe).
4. Appends to `release_log` and sets a task value `released_days`.

So **one run of the daily job = one day of file arrivals**, which makes late data, SCD2 changes and
day-by-day report changes visible in demos.

### 5.3 Bronze: raw ingestion with Auto Loader

File: `src/transformations/bronze/wallet360_bronze.sql`

Six **streaming tables** built with `STREAM read_files(...)` (Auto Loader) from
`/Volumes/${catalog}/landing/files/incoming/<feed>/`:

| Table | Format | Expectation (warn only) |
| --- | --- | --- |
| `wallet_events` | JSON | `event_id IS NOT NULL`, `_rescued_data IS NULL`; `CLUSTER BY (txn_id)` |
| `wallet_customers` | CSV | `wallet_account_id IS NOT NULL` |
| `bank_customers` | CSV | `cif_id IS NOT NULL` |
| `kyc_records` | JSON | `kyc_ref IS NOT NULL` |
| `bank_links` | CSV | `link_id IS NOT NULL` |
| `merchants` | CSV | — |

Principles:

- `inferColumnTypes => false`: **every column is STRING**. A bad value can never break ingestion; typing
  happens in silver, and any silver bug can be replayed from bronze (ADR-001).
- `schemaEvolutionMode => 'addNewColumns'`: when `merchant_category` appears on day 10, Auto Loader adds the
  column (the first update after that restarts once, which is expected).
- `rescuedDataColumn => '_rescued_data'`: values that don't fit the schema are kept, not lost.
- Lineage columns: `source_file` (`_metadata.file_path`), `file_landed_at`, `ingested_at`.
- Expectations **only measure**; nothing is dropped. Duplicates and bad rows stay.

Plus two health-check materialized views: `bronze_load_summary` (rows/files/rescued rows per table) and
`bronze_duplicate_events` (event_ids that arrived more than once and in which files).

Incremental behaviour: Auto Loader keeps a checkpoint of processed files, so each pipeline update only reads
files that newly appeared in `incoming/`.

### 5.4 Silver: typing, quarantine, deduplication, SCD2

#### 5.4.1 Wallet transactions (`silver/wallet_txn.py` + `wallet360/silver.py`)

```
bronze.wallet_events
   └─► wallet_events_typed_v      (temporary view; every DQ rule evaluated ONCE)
         ├─► wallet_txn_quarantine   rows with ≥1 failed rule  (streaming table, kept forever)
         └─► wallet_events_valid_v   rows with no failure
               └─► wallet_txn        AUTO CDC SCD1 keyed on txn_id
```

**Typing (`type_wallet_events`)**

1. Trim/upper-case IDs and codes; turn empty `original_txn_id` into NULL.
2. **Amount:** strip commas → `amount_clean`. Resolve the unit:
   `coalesce(declared amount_unit, UNIT_BY_SOURCE[source_system])` where the contract is
   `wallet_app_v2→PAISA, partner_api→NPR, legacy_ussd→NPR`. Then
   - PAISA → `try_cast(amount AS BIGINT)`
   - NPR → `round(DECIMAL(18,2) × 100)` as BIGINT
   - `unit_inferred = true` when no unit was declared
   - `unit_conflict = true` when PAISA is declared but the value has a decimal point.

   Money is stored as exact **BIGINT paisa**; `amount_npr DECIMAL(18,2)` is derived. The unit is **never
   guessed from the size of the number** (ADR-002).
3. **Timestamp:** if the string ends in `Z` or `±hh:mm`, cast directly; otherwise it's naive USSD time, which
   by contract is Nepal time → `to_utc_timestamp(..., 'Asia/Kathmandu')`. All three styles become the same UTC
   instant (tested).
4. **Arrival date** is extracted from the file path `arrival_date=YYYY-MM-DD`.
5. **DQ rules** (`DQ_RULES`, priority order). Each is a SQL predicate that must be TRUE:

   | Rule | Predicate (must be true) |
   | --- | --- |
   | PARSE_ERROR | `event_id` and `txn_id` not null (truncated JSON lines have neither) |
   | NULL_WALLET | `wallet_account_id` not null |
   | BAD_TIMESTAMP | parsable and `≤ ingested_at + 10 min` |
   | UNKNOWN_EVENT_TYPE | in TOPUP, P2P_TRANSFER, MERCHANT_PAYMENT, WITHDRAWAL, REFUND |
   | UNKNOWN_UNIT | a unit could be resolved |
   | UNIT_CONFLICT | not PAISA-with-decimal |
   | UNPARSEABLE_AMOUNT | amount parsed (unless already failed on unit) |
   | NON_POSITIVE_AMOUNT | amount > 0 |
   | REFUND_WITHOUT_REF | a refund names its original txn |

   `add_dq_failures` wraps each predicate in `coalesce(pred, false)`, so a **NULL result counts as a failure**
   (a classic bug where `NULL IN (...)` silently passes is avoided; tested). `dq_failures` holds **all**
   failed rules, `primary_reason` the first one.

   The same dict is also attached as `@dp.expect_all(silver.DQ_RULES)` (warn level) on the typed view, so the
   pipeline UI shows pass/fail counts per rule. The actual routing is done by filtering on `dq_failures`
   ("route, don't drop", ADR-003).

**Valid events (`valid_events`)** add:

- `status_rank` (INITIATED=1, SUCCESS/FAILED=2, REVERSED=3)
- `event_date_npt` (Nepal calendar day of the event)
- `is_late = arrival_date > event_date_npt + 1 day`
- `amount_npr`

**Deduplication with AUTO CDC SCD1** on `txn_id`, sequenced by the struct
`(event_ts, status_rank, ingested_at, source_file, event_id)`:

- exact duplicates (D1) and retries (D2) collapse to one row;
- out-of-order `INITIATED` arriving after `SUCCESS` (D3) loses, because `SUCCESS` has the later `event_ts`
  (and higher `status_rank` on a tie);
- the trailing `ingested_at, source_file, event_id` make every copy's sequence value unique, which AUTO CDC
  requires.

This is a **key-based** dedup, not a watermark-based one, so very late duplicates are still caught and no
unbounded state is kept (ADR-004). `wallet_txn` is liquid-clustered by `(event_date_npt, wallet_account_id)`.

Result on the full dataset: 21,689 bronze lines → **10,433 silver transactions** (exactly the generated count)
+ **109 quarantined** events.

#### 5.4.2 Customer sources (`silver/customers.py`)

Each source gets a cleaning **temporary view** with expectations, then an AUTO CDC flow:

| Target | Key | Type | Sequence | Notes |
| --- | --- | --- | --- | --- |
| `dim_wallet_customer` | `wallet_account_id` | **SCD2** | `updated_at` | `apply_as_deletes: op='DELETE'`; `track_history_except_column_list = [updated_at, ingested_at, source_file]` |
| `dim_bank_customer` | `cif_id` | **SCD2** | `updated_at` | same pattern |
| `kyc_record` | `kyc_ref` | SCD1 | `(verified_at, ingested_at)` | |
| `bank_link` | `link_id` | SCD1 | `(updated_at, ingested_at)` | |
| `merchant` | `merchant_id` | SCD1 | `ingested_at` | |

Cleaning helpers from `wallet360/silver.py`:

- `norm_phone`: strip non-digits; 13 digits starting with `977` → last 10; 10 digits → keep; else NULL. All
  five wallet formats become `9841234567`.
- `clean_email`: lower/trim, empty → NULL.
- `digits` (citizenship): `27-01-75-12345`, `27/01/75/12345`, `27017512345` → `27017512345`.
- KYC DOB: `try_to_date(dob, 'dd/MM/yyyy')`.
- Bank name: concat first/middle/last, `initcap`.

Why normalise **before** CDC: if `+977-984…` and `984…` were compared raw, a re-send in another format would
look like a change and open a fake SCD2 version. With normalisation + excluding audit columns from history
tracking, the 20 `C_NOOP` wallets keep exactly one version. AUTO CDC's `sequence_by` makes the out-of-order
`C_OOO` updates land in event order.

SCD2 output columns `__START_AT` / `__END_AT`: the current row has `__END_AT IS NULL`.

Expectations: `expect_all_or_drop` for things that make a row unusable (missing key or `updated_at`),
`expect_all` (warn) for things worth measuring (unparsed phone, invalid KYC level, missing citizenship).

#### 5.4.3 Refund linking (`silver/refund_link.py` → `features.refund_link`)

A **materialized view** over `wallet_txn`. Each successful REFUND is left-joined to its parent by
`original_txn_id`:

| Status | Condition |
| --- | --- |
| `MATCHED_OVER_REFUND` | parent found and refund > parent amount |
| `MATCHED` | parent found |
| `PENDING_PARENT` | no parent yet and refund is within 72 h of the **latest event time in the data** |
| `ORPHAN` | no parent and older than 72 h |

Using data time (max `event_ts`) instead of wall-clock time makes results reproducible (ADR-012). Because
it's a materialized view, a refund whose parent arrives late moves from `PENDING_PARENT` to `MATCHED` on the
next refresh with no special code. Final result: 30 `ORPHAN`, 10 `MATCHED_OVER_REFUND` (tested).

### 5.5 Identity resolution: one person from three systems

Notebook `03_identity_resolution.py` calls `identity.resolve(...)`. It's a **job task, not a pipeline**,
because it needs analyst decisions from a table people write to, the previous run's person IDs, and a MERGE
that writes only real changes (ADR-007). Inputs: the current SCD2 rows (`__END_AT IS NULL`) of both dims,
`kyc_record`, `bank_link`, `match_decisions`, and the previous `person_xref`.

```mermaid
flowchart LR
  A[1 standardise_records] --> B[2 deterministic_edges]
  A --> C[3 candidate_pairs<br/>blocking] --> D[4 score_pairs]
  B & D --> E[5 final_edges<br/>+ analyst decisions]
  E --> F[6 connected_components<br/>union-find]
  F --> G[7 assign_person_ids<br/>stable]
  G --> H[8 build_person_master<br/>survivorship]
  G --> I[MERGE person_xref]
```

**Step 1 · Standardise.** One row per source record with `source_key` (`WALLET:W000045`, `BANK:CIF1000037`,
`KYC:KYC-000123`), phone, email, DOB, citizenship, city, kyc_level, and:

- `name_tokens`: lower-case, remove dots and punctuation, split, **drop Nepali middle names / honorifics**
  (`bahadur, bdr, prasad, kumar, kumari, maya, devi`), dedupe, **sort**. So `THAPA, SITA KUMARI`,
  `Sita Thapa`, `sita kumari thapa` all become `[sita, thapa]`; `K.C., Ram Bahadur` becomes `[kc, ram]`.
- `display_name`: `THAPA, SITA KUMARI` → `Sita Kumari Thapa`.
- `priority`: KYC=1, BANK=2, WALLET=3 (for survivorship).

**Step 2 · Deterministic edges.** Links the systems already assert: active `bank_link` rows
(`WALLET ↔ BANK`, rule `BANK_LINK`) and KYC `linked_wallet_account_id` (`KYC ↔ WALLET`, rule
`KYC_AGENT_LINK`). Edges to records that no longer exist (e.g. closed wallets) are dropped. Each pair is
stored canonically (`left_key < right_key`).

**Step 3 · Blocking.** Comparing all ~1,055² pairs would be wasteful, so each record emits block keys:
`P:<phone>`, `E:<email>`, `C:<citizenship>`, `N:<name_norm>|<dob>`. Only records sharing a key are compared.
Keys shared by more than `HOT_KEY_LIMIT = 50` records are ignored (e.g. a call-centre phone).

**Step 4 · Scoring** (weights in `config.MATCH_WEIGHTS`, ADR-006):

| Evidence | Points |
| --- | --- |
| citizenship equal | +60 |
| phone equal | +50 |
| email equal | +40 |
| DOB equal | +15 |
| DOB **conflict** (both present, different) | −40 |
| name similarity `max(Jaccard of tokens, 1 − Levenshtein/len)` | × 30 |
| name similarity < 0.5 | −20 |

Bands: **AUTO ≥ 80**, **REVIEW 50–79**, NO_MATCH < 50. Each pair keeps a human-readable `evidence` string,
e.g. `phone, email, name 1.0`.

**Step 5 · Final edges.** deterministic ∪ AUTO ∪ analyst `SAME` − analyst `NOT_SAME`. Analyst decisions
are stored in `silver.match_decisions` and respected on **every** rerun.

**Step 6 · Connected components** (union-find on the driver, ADR-008). Transitive: if wallet A↔bank B
(bank link) and wallet C↔bank B (bank link), then A, B, C are one person. This is exactly how the R05
multi-account fraudsters get linked: burner-SIM wallets share nothing except the cash-out bank account.
Root = smallest key in the cluster (deterministic).

**Step 7 · Stable person IDs** (`assign_person_ids`):

- Each cluster votes with its members' previous `person_id`s; the most common wins.
- If two clusters claim the same old ID (a split), the cluster with **more** members keeps it.
- New clusters get `P` + first 10 hex chars of `sha1(root)`, with a suffix on collision.

Tested: reruns give identical IDs; a new record joining a cluster doesn't change its ID even if it changes
the cluster root; on a split the larger part keeps the ID.

**Step 8 · Survivorship → `person_master`** (golden record):

- name, DOB, citizenship: non-null first, then source priority (KYC > BANK > WALLET), then newest;
- phone, email, city: non-null first, then **newest**, then priority;
- `kyc_level` = FULL if any wallet is FULL;
- `wallet_ids`, `n_wallets`, `n_bank_records`, `n_kyc_records`, `n_source_records`.

**Writing results** (notebook):

- `MERGE INTO silver.person_xref` — insert new records; update only when `person_id` changed (saving the old
  one as `previous_person_id`) or when cluster size/link rules changed; `WHEN NOT MATCHED BY SOURCE THEN
  DELETE` for records that no longer exist. Because only real changes are written, `table_changes()` on this
  table (change data feed) is the **audit trail** of who was linked to whom and when.
- Overwrite `identity_records`, `match_candidates`, `person_master`.
- Create view `match_review_queue`: REVIEW-band pairs without a decision, with both sides' details side by
  side, ordered by score.
- Append a row to `identity_run_log`.

Result: **1,055 source records → 403 persons** (400 real people). Pairwise precision 99.7%, recall 99.5%;
the only wrong link is the planted father/son case. 6 pairs go to the review queue.

### 5.6 Gold: point-in-time facts, features, fraud rules, report

File: `src/transformations/gold/wallet360_gold.py`, logic in `src/wallet360/features.py`.
Everything except one table is a **materialized view** recomputed from silver, so late events and corrected
identity links automatically fix past days (ADR-009).

**`fact_wallet_txn`** (`build_fact`) — one row per transaction with:

- the **SCD2 version valid at transaction time**: join `dim_wallet_customer` on
  `event_ts >= __START_AT AND (__END_AT IS NULL OR event_ts < __END_AT)` → `wallet_phone`, `kyc_level`,
  `customer_version_from`. A transaction before a phone change carries the old phone (point-in-time
  correctness, ADR-010);
- `person_id` of the wallet and `counterparty_person_id` of the P2P counterparty (from `person_xref`);
- `person_key` = `person_id` or `UNRESOLVED:<wallet>` if no person;
- `risk_date` = Nepal calendar day (ADR-011: 02:00 NPT on 19 Nov is still 18 Nov UTC);
- `direction` OUT for P2P/merchant/withdrawal, IN otherwise; `ts_sec`; `is_success`.

Clustered by `(risk_date, person_key)`.

**`customer_velocity`** — for every successful outgoing transaction, backward-looking range windows only
(`RANGE BETWEEN n-1 PRECEDING AND CURRENT ROW`, so no feature sees the future):

| Feature | Window |
| --- | --- |
| `wallet_txn_count_1h` | wallet, 1 h |
| `wallet_amount_24h_npr` | wallet, 24 h |
| `wallet_distinct_counterparties_24h` / `wallet_distinct_devices_24h` | wallet, 24 h |
| `wallet_avg_amount_prior_30d_npr` | wallet, prior 30 days (excludes current) |
| `person_amount_24h_npr` | **person**, 24 h, across all wallets |
| `person_wallets_used_24h` | person, 24 h |

**`risk_flags`** — the union of the 7 rules (section 6), each row: `rule_id, risk_date, person_id,
wallet_account_id, txn_id, amount_npr, evidence, severity`. Thresholds are read from
`silver.risk_rule_config` at refresh time (`rule_config_from_rows` overlays table values on code defaults),
so the risk team can tune a rule with an `UPDATE` + gold refresh, no deployment (ADR-013).

**`daily_risk_summary`** — the report. For every Nepal day × rule: `flagged_events`, `flagged_persons`,
`flagged_amount_npr`, day `total_txns`, `total_amount_npr`, `active_persons`, `flag_rate`,
`late_txns_included` (how many late transactions this day already contains) and `quarantined_events_arrived`.
A full grid is produced (rules with zero hits still appear).

**`person_risk_profile`** — golden record + 30-day activity + `rules_hit`, `flag_count`, and `risk_tier`
(HIGH ≥ 2 flags, WATCH = 1, NORMAL = 0).

**`dq_daily_summary`** — by arrival day: quarantined events per primary reason, and late transactions arrived.

**`wallet_velocity_live`** — the one **streaming table**. Reads bronze events directly, re-applies the silver
typing in-stream, keeps successful P2P transfers, applies `withWatermark("event_ts", "2 hours")` +
`dropDuplicatesWithinWatermark(["txn_id"])`, and counts per wallet per 1-hour event-time window. Bounded
state and low latency, but events more than 2 h late are **dropped here by design**. Comparing it to the
daily MV for 10 Nov shows the trade-off (demo 5, tested by
`test_watermark_drops_very_late_events_in_the_live_view`).

Inputs not produced by a pipeline (`person_xref`, `person_master`, `risk_rule_config`) are read as regular
tables; the job ordering guarantees identity resolution ran first.

### 5.7 Quality checks: scoring against ground truth

`04_quality_checks.py`, last task of the daily job.

**Always-on invariants:**

- no duplicate `txn_id` in `silver.wallet_txn`;
- every distinct bronze `txn_id` is either in silver or in quarantine (nothing silently lost);
- every current source record has a `person_id`;
- only R01–R07 appear in `risk_flags`;
- all silver amounts are positive integers.

**Ground-truth checks** (only once every generated day has been released):

- silver transaction count = generated count;
- quarantine count per reason = planted defects per reason;
- identity pairwise precision ≥ 0.99 and recall ≥ 0.99 against `person_truth.csv`;
- fraud recall per rule = 100% of planted `FRAUD` people caught.

Results are displayed as a PASS/FAIL table; with `fail_on_error=true` (default) any failure raises and fails
the job, so a regression can't silently ship a wrong report (ADR-014).

---

## 6. The seven fraud rules in detail

All in `features.py`. Defaults from `config.DEFAULT_RULE_CONFIG` (illustrative, not regulatory). Most rules
use `_first_per` to emit only one flag per person/wallet per day.

| Rule | Severity | Logic | Needs identity? |
| --- | --- | --- | --- |
| **R01 velocity burst** | MEDIUM | Successful outgoing P2P per **wallet**; rolling 1 h count ≥ `max_p2p_per_hour` (10). | no |
| **R02 SIM swap** | HIGH | From SCD2 history (`phone_changes` uses `lag(phone)` over versions): a successful P2P ≥ NPR 50,000 within 24 h after a phone change **and** it is the person's first-ever payment to that counterparty. Evidence includes change time, counterparty and device. | no, but needs SCD2 |
| **R03 structuring** | HIGH | Successful outgoing amounts in [90,000, 100,000) per **person**; rolling 24 h count ≥ 4. | across wallets |
| **R04 refund abuse** | MEDIUM | Refunds with link status `ORPHAN` or `MATCHED_OVER_REFUND` per **person**; rolling 7 days count ≥ 3 and sum ≥ NPR 10,000. | across wallets |
| **R05 multi-account** | MEDIUM | `person_master.n_wallets ≥ 3`. | **yes** |
| **R06 limit splitting** | HIGH | Per person per day: ≥ 2 wallets used, person total > the highest wallet limit (MIN 25,000 / FULL 500,000), **and every wallet is under its own limit**. | **yes** |
| **R07 mule fan-in** | HIGH | Incoming successful P2P grouped by the **receiving person**; distinct sending persons in 24 h ≥ 8. | **yes** |

R05–R07 are the reason identity resolution exists: without linking, the multi-account fraudster's wallets
look like four unrelated small customers, limit-splitting wallets each stay under the limit, and a mule's
inflows are spread across wallets.

Result on the dataset: **33/33 planted fraud cases caught across all 7 rules, no false positives on the near
misses**. The only false positive is the planted father/son R05 flag, which disappears after an analyst
rejects the match.

---

## 7. Worked examples

### 7.1 One transaction, from file to report

1. Day 12 file `incoming/events/arrival_date=2026-11-12/events_20261112.json` contains two lines for
   `TXN0000003742` (a top-up from `partner_api`): `INITIATED` and `SUCCESS`, amount `"1,000.00"`, unit `NPR`,
   ts `2026-11-12T09:19:58Z`. Say the day-13 file also contains an exact copy of the `SUCCESS` line (D1).
2. **Bronze** stores all three lines as strings with their `source_file`.
3. **Silver typing**: `amount_clean = "1000.00"`, unit NPR → `amount_paisa = 100000`; ts has `Z` → UTC as is;
   `arrival_date = 2026-11-12`; all DQ rules pass.
4. **AUTO CDC SCD1** on `TXN0000003742`: the SUCCESS rows have a later `event_ts` / higher `status_rank` than
   INITIATED, so one row with `status = SUCCESS` remains. The duplicate copy has the same event time and rank
   but a different `source_file`/`ingested_at`, so it gets a unique sequence and collapses into the same key.
5. **Gold fact**: joined to the wallet's SCD2 version valid at 09:19 UTC, mapped to its `person_id`,
   `risk_date = 2026-11-12` (Nepal date), `direction = IN` (top-up).
6. **Daily report**: counted in `total_txns` for 12 Nov.

If the same transaction had arrived on 15 Nov instead (D4), it would still be counted on 12 Nov after the
15 Nov run, and `late_txns_included` for 12 Nov would go up.

### 7.2 Sita Thapa and the SIM swap (demo wallet W000045)

- Wallet: `Sita Thapa`, KYC: `THAPA, SITA KUMARI` with `linked_wallet_account_id = W000045`, bank CIF linked
  via a bank link. Deterministic edges already join all three; scoring agrees (same name tokens `[sita,
  thapa]` → 30, phone +50, DOB +15 = 95, AUTO).
- On 18 Nov 09:15 NPT her phone changes. With `release=17` the dim has **one** version. After day 18 lands it
  has **two**: old phone until `2026-11-18 03:30 UTC`, new phone after.
- 4–8 hours later a transfer of NPR 50k–80k goes to a counterparty she has never paid, from a new device.
  `rule_sim_swap` finds: phone change within 24 h ✔, amount ≥ 50,000 ✔, first payment to that counterparty
  ✔ → **R02 flag** the same day.

### 7.3 The father/son wrong match (W000164)

- Son Hari Prasad Shrestha: two MIN wallets + CIF (both wallets bank-linked). Father Hari Bahadur Shrestha:
  one MIN wallet with the **son's phone** and the **family email**, no DOB (MIN KYC).
- Father wallet vs son wallet: phone +50, email +40, name tokens both `[hari, shrestha]` (middle names
  dropped) +30, no DOB to conflict → 120, **AUTO**. The son's cluster now has 3 wallets → **false R05 flag**.
- Analyst (demo 3) inserts `NOT_SAME` rows for the father's AUTO pairs into `match_decisions`.
- Rerun: those edges are removed, the cluster splits. The son's side is larger, so **the son keeps his
  person_id**; the father gets a new one, with `previous_person_id` recording the move. R05 flag is gone, the
  change data feed on `person_xref` shows the update. Tested by
  `test_rejecting_the_wrong_match_removes_the_false_flag` (exactly 6 R05 flags remain = the 6 real ones).

### 7.4 Multi-account fraudster (R05)

One person, 1 normal wallet + 2–3 burner-SIM MIN wallets with no email and name variants. Nothing in common
between the wallets except that every one is bank-linked to the **same CIF**. Deterministic `BANK_LINK`
edges make a star around the CIF; connected components merge it all into one person with 3–4 wallets → R05.

---

## 8. Testing locally

```bash
uv sync                                             # .venv + pytest + pyspark 4.0/4.1 (needs Java 17)
uv run pytest -q                                    # 32 tests, ~1.5 min per the README
```

`conftest.py` creates one local Spark session (`local[2]`, UTC, ANSI on) and generates one dataset into a
temp dir per test session.

`local_lakehouse.py` is a **stand-in for Databricks** used only by tests:

| Databricks | Local imitation |
| --- | --- |
| Auto Loader | `bronze()` reads `releases/day_01..max_day` files with `_metadata.file_path`; adds missing columns |
| AUTO CDC SCD1 | `scd1()`: latest row per key by the sequence columns |
| AUTO CDC SCD2 | `scd2()`: hash of tracked columns; new version only when the hash changes or a delete happens; `__START_AT`/`__END_AT` via `lead` |
| Tables | `localCheckpoint` to materialise each layer once |
| Pipelines/notebook | `silver_layer`, `identity_layer`, `gold_layer` call the **same** `wallet360.*` functions |

Because `bronze(max_day=N)` can stop at any day, tests can reproduce "before/after day 18" or "day 10 total
before and after late data".

What each test file covers:

- **test_normalisation.py**: 5 phone formats → 10 digits; name tokens ignore order/case/punctuation/middle
  names; display name reorder; three units → same paisa; unit conflict & unknown unit quarantined; three
  timestamp styles → same instant; NULL predicate fails; arrival date from folder; future ts → BAD_TIMESTAMP.
- **test_identity_units.py**: transitive clusters; stable IDs; new member keeps ID; split keeps ID for the
  larger part.
- **test_generator.py**: deterministic; every rule planted ≥ 3 times; 31 arrival days; no shared ID column.
- **test_end_to_end.py**: one row per txn; out-of-order keeps final state; quarantine = planted; refund link
  counts; identity precision/recall ≥ 0.99 with only the father/son wrong; family phone never merged; all
  fraud caught without false positives; wrong-match rejection; IDs survive reruns; SCD2 phone change demo;
  no-op resend; late events change an earlier day; watermark drops very-late events in the live stream.
- **test_no_hardcoded_catalogs.py**: scans `src/` and `resources/` `.py`/`.sql` for things like `dev_bronze`
  or `/Volumes/<literal>/`; fails if found (escape hatch: comment `allow-hardcoded-catalog`).

---

## 9. CI/CD, environments and configuration

**`.github/workflows/ci.yml`**

1. Job `test` (every push to main, every PR, manual): Ubuntu, Python 3.12, Java 17 (Temurin),
   `uv sync --locked`, `uv run pytest -q`.
2. Job `deploy-dev` (after tests, not on PRs): installs the Databricks CLI; if `DATABRICKS_HOST` and
   `DATABRICKS_TOKEN` secrets exist, runs `bundle validate -t dev` and `bundle deploy -t dev`; otherwise
   prints a skip message.

**Configuration flow**

```
databricks.yml variables ──► resources/*.yml pipeline `configuration:` ──► spark.conf.get('catalog') in pipeline code
                          └► job parameter `catalog` ──► dbutils.widgets.get('catalog') in notebooks
```

**Tunable at runtime (no deploy):** `silver.risk_rule_config` (rule thresholds), `silver.match_decisions`
(analyst decisions).

**Tunable in code (`config.py`):** unit contract, event types, middle-name tokens, match weights and bands,
hot-key limit, default thresholds, rule severities, refund grace period (72 h).

**`.vscode/`**: recommended extensions (Databricks, Python, Pylance, YAML, Ruff); pytest enabled on
`src/tests`; the bundle JSON schema for YAML autocompletion; `# COMMAND ----------` as notebook cell marker;
`__builtins__.pyi` imports `databricks.sdk.runtime` so `spark`, `dbutils`, `display` aren't flagged as
undefined.

**Free Edition limits** shaped the design: serverless only, one active pipeline at a time, ≤ 5 concurrent job
tasks, one small SQL warehouse → strictly sequential tasks and a ~10k-transaction dataset.

---

## 10. Demo scripts

Run in the SQL editor (`USE CATALOG wallet360_dev;` at the top; change it if you deployed to `workspace`).

| # | File | What it shows |
| --- | --- | --- |
| 1 | `01_identity_before_after.sql` | records per system → persons; Sita Thapa across 3 systems; golden record; match evidence; review queue; people with several wallets |
| 2 | `02_scd2_phone_change.sql` | W000045 history before/after day 18; point-in-time phone per txn; R02 flag; no-op resends; out-of-order W000086 |
| 3 | `03_wrong_match_reject.sql` | father/son cluster + evidence; false R05; insert NOT_SAME; rerun; IDs and CDF audit trail |
| 4 | `04_quarantine_tour.sql` | quarantine reasons; UNIT_CONFLICT rows traced to the raw bronze row; accepted unit mix; DQ trend; bronze health |
| 5 | `05_late_and_duplicate_events.sql` | bronze vs silver counts; out-of-order; lateness histogram; past day changing; refund states; live vs daily |
| 6 | `06_daily_risk_report.sql` | the report; flags with evidence; risk profiles; rules vs ground truth; tuning a threshold |
| 7 | `07_delta_features.sql` | DESCRIBE HISTORY, time travel, RESTORE, change data feed, OPTIMIZE, liquid clustering, CHECK constraint |

Suggested flow: `release=17` → demos 1, 4, 5, 2 (part 1) → `release=next` (day 18) → demo 2 (part 2) →
demo 3 → `release=all` → demos 5 (live vs daily), 6, 7.

---

## 11. Table catalogue

| Schema | Object | Built by | Kind |
| --- | --- | --- | --- |
| landing | Volume `files` (`staging/`, `incoming/`) | 00_setup | Volume |
| landing | `release_log` | 00_setup / 02_release_files | Delta table |
| bronze | `wallet_events`, `wallet_customers`, `bank_customers`, `kyc_records`, `bank_links`, `merchants` | bronze pipeline | streaming tables |
| bronze | `bronze_load_summary`, `bronze_duplicate_events` | bronze pipeline | MVs |
| silver | `wallet_txn` (SCD1), `wallet_txn_quarantine` | silver pipeline | streaming tables |
| silver | `dim_wallet_customer`, `dim_bank_customer` (SCD2), `kyc_record`, `bank_link`, `merchant` (SCD1) | silver pipeline | streaming tables |
| silver | `refund_link` | silver pipeline | MV |
| silver | `risk_rule_config`, `match_decisions` | 00_setup (edited by people) | Delta tables |
| silver | `person_xref` (CDF on), `identity_run_log` | 00_setup + 03_identity | Delta tables |
| silver | `identity_records`, `match_candidates`, `person_master` | 03_identity (overwrite) | Delta tables |
| silver | `match_review_queue` | 03_identity | view |
| silver | `pii_entitlements`, functions `mask_phone`, `mask_citizenship`, `has_pii_access` | 00_setup (edited by people) | Delta table + SQL UDFs |
| silver | `wallet_txn_merge`, `wallet_txn_merge_state` | 05_wallet_txn_merge (MERGE twin of `wallet_txn`) | Delta tables |
| gold | `fact_wallet_txn`, `customer_velocity`, `risk_flags`, `daily_risk_summary`, `daily_flag_rate`, `person_risk_profile`, `dq_daily_summary` | gold pipeline | MVs |
| gold | `wallet_velocity_live` | gold pipeline | streaming table |
| gold | `rule_performance`, `rule_performance_history` | 04_quality_checks | Delta tables |
| gold | `maintenance_benchmark` (+ throw-away `bench_wallet_txn`) | 06_optimize_vacuum_benchmark | Delta tables |

Masked columns (ADR-015): `phone`, `wallet_phone`, `citizenship_no` wherever they appear in silver and gold.
Dashboard and alert: `resources/wallet360_risk.dashboard.yml`, `resources/wallet360_flag_rate.alert.yml`.

---

## 12. Key design decisions, in plain words

(Full text in `docs/decisions.md`.)

1. **Bronze = strings, keep everything.** Never lose a row because of a type error; always able to replay.
2. **Money = BIGINT paisa**, units from a per-source contract, never from magnitude.
3. **Route, don't drop.** Bad rows go to quarantine with all reasons; expectations only measure.
4. **Deduplicate by business key** (AUTO CDC on `txn_id`), not by watermark: handles very late duplicates and
   keeps no unbounded state.
5. **AUTO CDC for declarative CDC/SCD**, MERGE only where state and human decisions matter (identity).
6. **Identity = trusted links + scored evidence + human review**, with blocking and hot-key protection.
7. **Stable person IDs + change-only MERGE + change data feed** = an audit trail of identity changes.
8. **Union-find on the driver** at this scale; GraphFrames / label propagation at bank scale.
9. **Two speeds:** materialized views as system of record (late data corrects history), one watermarked
   stream for low latency (drops very-late data by design).
10. **Point-in-time correctness:** backward windows only, SCD2 version valid at txn time.
11. **Report day = Nepal calendar day.**
12. **Orphan refund is a state** with a 72 h data-time grace period, not an error.
13. **Rules are data** owned by the risk team.
14. **Ground truth is planted and checked automatically**, locally and in the job.

---

## 13. Small inconsistencies noticed during the review

None of these affect results; they are worth knowing or tidying up.

| Where | Observation |
| --- | --- |
| `src/tests/test_end_to_end.py` docstring | Mentions `src/notebooks/05_quality_checks.py`; the notebook is `04_quality_checks.py`. |
| `demo/06_daily_risk_report.sql` | Hard-codes `/Volumes/wallet360_dev/...` in `read_files` (the catalog guard only scans `src/` and `resources/`). Change it if you deploy to another catalog. All demo files also hard-code `USE CATALOG wallet360_dev`. |
| `src/data_generator/generate.py` (`build_fraud`) | Comment "R06 near miss: legit people with two FULL wallets" actually plants an **R05** near miss (the code uses `R05_MULTI_ACCOUNT`). |
| `identity.build_person_master` | `best("display_name", True).alias("full_name")` followed by `.withColumnRenamed("display_name", "full_name")`: the rename is a no-op. |
| `bronze_load_summary` | Covers 5 of the 6 bronze tables (not `merchants`). |
| `docs/architecture.md` | Lists `silver.merchant` only in the schema table, not in the diagram. Cosmetic. |

I did not run the test suite while writing this guide (it needs Java 17 + PySpark). The result numbers here
come from the README and `data/_truth/summary.json`.

---

## 14. Glossary

| Term | Meaning here |
| --- | --- |
| **Auto Loader / `read_files`** | Incrementally ingests new files from a folder, tracking which were already read. |
| **Lakeflow Spark Declarative Pipelines** | Databricks' declarative pipeline framework (`pyspark.pipelines` / `CREATE STREAMING TABLE`), formerly DLT. |
| **Streaming table** | A table fed incrementally (append / CDC). |
| **Materialized view (MV)** | A table recomputed (incrementally where possible) from its query on every pipeline update. |
| **Expectation** | A data-quality constraint on a dataset: warn, drop, or fail. |
| **AUTO CDC** | `create_auto_cdc_flow`: applies change rows to a target by key, ordered by `sequence_by`, as SCD1 or SCD2. |
| **SCD1 / SCD2** | Keep only the latest row / keep a full history of versions with validity intervals. |
| **Point-in-time join** | Joining each fact to the dimension version valid at the fact's timestamp. |
| **Watermark** | How long a stream waits for late events before finalising a window and dropping older ones. |
| **Change data feed (CDF)** | Delta feature that records row-level inserts/updates/deletes per table version (`table_changes`). |
| **Liquid clustering** | `CLUSTER BY` data layout that can be changed without rewriting the table. |
| **Blocking** | Only comparing records that share a cheap key, to avoid an all-pairs comparison. |
| **Survivorship** | Rules for which source's value wins in the golden record. |
| **CIF** | Customer Information File: the bank's customer ID. |
| **MIN / FULL KYC** | Wallet verification level; MIN has a lower daily limit and no DOB. |
| **Paisa** | 1/100 of a Nepali rupee (NPR). |
| **NPT** | Nepal Time, UTC+05:45. |

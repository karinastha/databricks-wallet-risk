# Wallet Risk 360 · fraud detection across linked identities

A Databricks lakehouse that produces a **daily wallet-fraud risk report at the level of the real person**.
The wallet app, the core bank and the agent KYC system share **no common ID**, so identities are resolved
first (deterministic links, scored matches, an analyst review queue). Fraud features are then computed across
every account a person controls.

Built for **Databricks Free Edition** (serverless only) with Auto Loader, Lakeflow Spark Declarative Pipelines,
expectations, a quarantine table, AUTO CDC (SCD1 + SCD2), MERGE, materialized views, a watermarked stream,
Lakeflow Jobs, Unity Catalog, Asset Bundles and GitHub Actions. It follows the conventions of the
`dlytica-gcp/databricks-bootcamp-nov-2026` DataEngineering track. All people and data are synthetic.

> Project idea: combines bootcamp Project 1 (Digital Wallet) and Project 5 (Customer 360).

---

## 1. Results (local end-to-end test run on the generated data, seed 42)

| Check | Result |
| --- | --- |
| Raw event lines in bronze | 21,689 (duplicates, late, bad rows included) |
| Transactions in silver | 10,433 = exactly the generated transactions (one row each) |
| Quarantined events | 109, every one a planted defect, 8 reason codes |
| Late transactions put on their correct day | 365 |
| Source records → resolved persons | 1,055 → 403 (400 real people) |
| Identity pairwise precision / recall | 99.7% / 99.5% before any review; the only wrong link is the planted father/son case |
| Unsure matches sent to the review queue | 6 pairs |
| Planted fraud caught | **33 / 33 across 7 rules, no false positives** except the planted wrong match, which disappears after the analyst rejects it |
| Hand-written MERGE vs AUTO CDC | identical `wallet_txn` (10,433 rows, every column), in arrival order **and** in reverse batch order |
| Personal data | phone and citizenship numbers masked in every silver/gold table unless the viewer is in `silver.pii_entitlements` |

Run `pytest -q` to reproduce (46 tests, one skipped on Windows without `winutils`; a few minutes on a laptop).
On Databricks, `04_quality_checks` scores the pipeline against the same ground truth after every run, writes the
score to `gold.rule_performance` (planted vs caught vs false positives per rule, shown on the dashboard) and fails
the job if anything regresses.

**Dashboard** (`Wallet Risk 360 · daily fraud risk`, deployed by the bundle): flags per day by rule, event flag
rate vs its 7-day baseline, top risky people (masked), rejected rows by reason, rule performance, and the
OPTIMIZE / VACUUM benchmark. A SQL alert fires when the flag rate jumps.
<!-- After deploying, add a screenshot: docs/img/dashboard.png -->

## 2. Architecture

```mermaid
flowchart LR
  V[(UC Volume<br/>landing/files)] -->|Auto Loader| B[Bronze<br/>raw STRING tables]
  B -->|expectations + AUTO CDC| S[Silver<br/>wallet_txn SCD1 · quarantine<br/>dim_* SCD2 · refund_link]
  S --> I[Identity resolution job task<br/>MERGE person_xref · person_master<br/>review queue + analyst decisions]
  I --> G[Gold<br/>point-in-time fact · velocity<br/>risk_flags R01-R07 · daily_risk_summary]
  B -->|watermark 2h| L[Gold live<br/>wallet_velocity_live]
  B -->|hand-written MERGE| M[silver.wallet_txn_merge<br/>must equal AUTO CDC]
  G --> Q[Quality checks<br/>gold.rule_performance]
  G --> D[AI/BI dashboard<br/>+ SQL alert on flag rate]
  E[(pii_entitlements)] -.->|column masks| S & G
```

Daily job (pipelines strictly one at a time, as Free Edition requires):
`release_files → bronze → silver → (identity_resolution → gold) ∥ wallet_txn_merge → quality_checks`.
Details: [docs/architecture.md](docs/architecture.md).

## 3. Repository structure

```
wallet_risk_360/
├── databricks.yml                     # bundle: variables (catalog, schemas, env), dev/prod targets
├── resources/
│   ├── wallet360_bronze.pipeline.yml  # Lakeflow pipeline (serverless), root_path ../src
│   ├── wallet360_silver.pipeline.yml
│   ├── wallet360_gold.pipeline.yml
│   ├── wallet360_setup.job.yml        # one-off: UC objects, PII masks + entitlements, data generation
│   ├── wallet360_daily.job.yml        # release -> bronze -> silver -> identity -> gold (+ MERGE twin) -> checks
│   ├── wallet360_maintenance.job.yml  # on demand: OPTIMIZE / VACUUM benchmark
│   ├── wallet360_risk.dashboard.yml   # AI/BI dashboard (src/dashboards/*.lvdash.json)
│   └── wallet360_flag_rate.alert.yml  # SQL alert: flag rate jump
├── src/
│   ├── wallet360/                     # shared logic, imported by pipelines, notebooks AND tests
│   │   ├── config.py                  # unit contract, match weights, default rule thresholds
│   │   ├── silver.py                  # typing, unit/timestamp normalisation, DQ rules, cleaning
│   │   ├── identity.py                # standardise, block, score, cluster, stable IDs, survivorship
│   │   ├── features.py                # point-in-time fact, velocity, refund link, rules R01-R07, report, flag rate
│   │   ├── governance.py              # column masks + entitlement table (phone, citizenship_no)
│   │   ├── merge_cdc.py               # the hand-written MERGE twin of the AUTO CDC flow
│   │   └── evaluation.py              # rule_performance: planted vs caught vs false positives
│   ├── transformations/               # pipeline source (one folder per pipeline)
│   │   ├── bronze/wallet360_bronze.sql
│   │   ├── silver/wallet_txn.py · customers.py · refund_link.py
│   │   └── gold/wallet360_gold.py
│   ├── notebooks/                     # job tasks (Databricks notebook source format)
│   │   ├── 00_setup.py                # catalog, schemas, Volume, config/decision/xref tables
│   │   ├── 01_generate_data.py        # generator -> Volume staging/
│   │   ├── 02_release_files.py        # simulate arrival: staging/day_NN -> incoming/
│   │   ├── 03_identity_resolution.py  # resolve + MERGE person_xref, person_master, review queue
│   │   ├── 04_quality_checks.py       # invariants + score against ground truth -> gold.rule_performance
│   │   ├── 05_wallet_txn_merge.py     # silver.wallet_txn rebuilt with MERGE + high-water mark
│   │   ├── 06_optimize_vacuum_benchmark.py  # small files -> OPTIMIZE -> VACUUM, timed
│   │   └── 99_reset.py                # replay the month from day 1
│   ├── dashboards/wallet360_risk.lvdash.json  # dashboard definition (3 pages + filters)
│   ├── data_generator/                # pure-stdlib synthetic data generator (+ Nepali name lists)
│   └── tests/                         # pytest: units, local end-to-end vs ground truth, catalog guard
├── data/                              # generated dataset (31 day-batches + _truth/), reproducible
├── demo/                              # 10 SQL demo scripts for the SQL editor
├── docs/                              # architecture, data contract, ADR log, interview notes
├── .github/workflows/ci.yml           # tests on every push; bundle validate/deploy when secrets exist
├── .vscode/                           # Databricks + Python extensions, pytest, notebook cell markers
├── pyproject.toml · pytest.ini · .gitignore
```

## 4. The data

`data/releases/day_01 … day_31`: one folder per **arrival** day (day 31 = late catch-up batch on 1 Dec 2026).
`data/_truth/`: what was planted (never read by the pipeline).

| Source | Rows | Messiness |
| --- | --- | --- |
| Wallet events (JSON lines) | 21,689 lines / 10,433 transactions, Nov 2026 | see defects below |
| Wallet customers (CSV, CDC) | 434 wallets | 5 phone formats, name order/case/transliteration, no DOB on MIN-KYC wallets |
| Bank customers (CSV) | 336 CIFs | name split in 3 fields, `+977-` phones, upper-case emails |
| Agent KYC (JSON lines) | 288 records | `THAPA, SITA KUMARI`, `dd/mm/yyyy`, citizenship `27-01-75-12345` / `27017512345` / `27/01/75/12345` |
| Bank links (CSV) | 274 links | the only reliable wallet↔bank join |

**Planted data defects:** exact duplicates (D1), retries with a new event id (D2), out-of-order status (D3),
1–3 days late (D4), more than 7 days late (D5), paisa/rupee mix (D6), unit conflicts and unknown units (D7),
orphan refunds (D8), refund before its parent (D9), over-refunds (D10), null wallet / non-positive amount /
future timestamp / unknown type / refund without a reference (D11), truncated JSON (D12), events before the
customer record (D13), a new field from day 10 (D14).

**Planted identity cases:** same phone, different person (spouses); same name, different person (3 × "Ram
Bahadur Thapa", 3 × "Sunita Shrestha"); transliteration (Sita/Seeta); a father and son sharing phone and email
(the wrong-match demo); an out-of-order customer update; re-sends that must not open SCD2 versions; KYC
upgrades; closed wallets.

**Planted fraud (7 rules):**

| Rule | Pattern | Needs linked identities? |
| --- | --- | --- |
| R01 velocity burst | 10+ P2P transfers in an hour | no |
| R02 SIM swap | phone change, then within 24h a large transfer to a new counterparty from a new device | no (needs SCD2) |
| R03 structuring | 4+ transfers of NPR 90,000–99,999 in 24h | across wallets |
| R04 refund abuse | 3+ orphan/over-refunds, NPR 10,000+ in 7 days | across wallets |
| R05 multi-accounting | one person with 3+ wallets (linked only through a shared cash-out bank account) | **yes** |
| R06 limit splitting | every wallet under its KYC daily limit, the person above it | **yes** |
| R07 mule fan-in | 8+ different people pay into one person's wallets within 24h | **yes** |

Thresholds are illustrative, not regulatory, and live in `silver.risk_rule_config`.

## 5. Prerequisites

| Tool | Why | Install |
| --- | --- | --- |
| Databricks Free Edition account | runs everything | <https://www.databricks.com/learn/free-edition> |
| VS Code | editor | <https://code.visualstudio.com> + the recommended extensions (prompted on open) |
| Databricks CLI (latest) | deploy and run the bundle | Windows `winget install Databricks.DatabricksCLI` · macOS `brew tap databricks/tap && brew install databricks` · Linux `curl -fsSL https://raw.githubusercontent.com/databricks/setup-cli/main/install.sh \| sh` |
| Python 3.10–3.12 | local tests and generator | <https://www.python.org> |
| Java 17 | local tests only (PySpark) | e.g. Temurin 17 |

## 6. Step by step

### A. Local setup in VS Code (15 minutes)

```bash
git clone <your-repo-url> wallet_risk_360 && cd wallet_risk_360
code .                                   # accept the recommended extensions
uv sync                                  # creates .venv, installs the project + dev group (pytest, pyspark)
uv run python src/data_generator/generate.py --out data   # optional: data/ is already included (same seed = same data)
uv run pytest -q                         # 32 passed in ~1.5 min
```

The Testing panel in VS Code picks the tests up automatically (`.vscode/settings.json`).

### B. Deploy to Databricks Free Edition (20 minutes)

1. **Sign up** for Free Edition and copy your workspace URL from the browser, e.g.
   `https://dbc-1a2b3c4d-5e6f.cloud.databricks.com`.
2. **Log in from the CLI** (opens a browser):
   ```bash
   databricks auth login --host https://dbc-1a2b3c4d-5e6f.cloud.databricks.com
   ```
3. **Set the host** in `databricks.yml`: replace `https://REPLACE-WITH-YOUR-WORKSPACE.cloud.databricks.com`
   in both targets.
4. **Validate and deploy:**
   ```bash
   databricks bundle validate
   databricks bundle deploy            # target dev: resources are prefixed "[dev <you>]"
   ```
5. **Create UC objects and generate the data in the Volume:**
   ```bash
   databricks bundle run wallet360_setup
   ```
   If your workspace refuses `CREATE CATALOG`, use the catalog every Free Edition workspace already has:
   ```bash
   databricks bundle deploy --var="catalog=workspace"
   databricks bundle run wallet360_setup
   ```
   Then also change `USE CATALOG wallet360_dev;` to `USE CATALOG workspace;` in the demo scripts.
6. **First load, days 1–17** (stops just before the phone-change day, ready for the SCD2 demo):
   ```bash
   databricks bundle run wallet360_daily_risk --params release=17
   ```
7. **Open the demos:** the bundle syncs `demo/*.sql` into your workspace (Workspace → Users → you →
   `.bundle/wallet_risk_360/dev/files/demo`). Open them in the SQL editor with the Free Edition SQL warehouse.
8. **One more day at a time** (each run = one arrival day):
   ```bash
   databricks bundle run wallet360_daily_risk            # release=next
   ```
   or everything that is left, including the late catch-up batch:
   ```bash
   databricks bundle run wallet360_daily_risk --params release=all
   ```
   After `all`, the quality-check task also checks every score against the ground truth (it writes
   `gold.rule_performance` after every run).
9. **Open the dashboard:** Dashboards → `[dev <you>] Wallet Risk 360 · daily fraud risk` (or
   `databricks bundle summary` for the link). It is published without embedded credentials: each viewer's
   queries run as themselves, so phone and citizenship numbers are masked unless they are entitled
   (`demo/08_pii_masking.sql`). The alert `Wallet Risk 360 · flag rate jump` runs at 07:30 Nepal time and
   e-mails you; open it under Alerts and click **Run** to evaluate it now.
10. **OPTIMIZE / VACUUM numbers** (about 5 minutes, any time after the first load):
   ```bash
   databricks bundle run wallet360_maintenance_benchmark
   ```
   Results: dashboard page "Table maintenance" and `demo/10_optimize_vacuum.sql`. A run on Free Edition
   serverless (12 Dec 2026, 284,360 rows = 40 copies of `wallet_txn` after day 21):

   | Stage | Files | Size | Files holding wallet W000045 | Lookup (median) | Full scan (median) |
   | --- | --- | --- | --- | --- | --- |
   | 400 small files | 400 | 6.06 MB | 400 | 544 ms | 505 ms |
   | `CLUSTER BY` + `OPTIMIZE FULL` (12 s) | 1 | 0.64 MB | 1 | 408 ms | 408 ms |
   | `VACUUM` (0 h, throw-away table) | 1 | 0.64 MB | 1 | 416 ms | 390 ms |

   400 → 1 file, 9.5× smaller on storage, and a lookup reads 1 file instead of 400. The time gain is modest
   (about 25%) because the whole table is only a few MB: here fixed query overhead dominates, while at bank scale
   the file count drives cost. VACUUM deleted the 400 old files, and time travel to the pre-OPTIMIZE version then
   failed, which is the trade-off.

**Upgrading an existing deployment** to this version: `databricks bundle deploy`, run `wallet360_setup` once
(creates the entitlement table and mask functions), then full-refresh silver and gold once so their tables pick up
the masked schemas (`databricks bundle run wallet360_silver --full-refresh-all`, same for gold), and run the daily
job.

**No CLI?** Workspace → Create → Git folder → paste your repo URL. Open `databricks.yml` in the workspace and
use the bundle **Deploy** button, then run the jobs from Jobs & Pipelines.

### C. Replay from day 1

Run `src/notebooks/99_reset.py`, then full-refresh the pipelines and run the daily job again:

```bash
databricks bundle run wallet360_bronze --full-refresh-all
databricks bundle run wallet360_silver --full-refresh-all
databricks bundle run wallet360_gold --full-refresh-all
databricks bundle run wallet360_daily_risk --params release=17
```

### D. Promote to "prod"

`databricks bundle deploy -t prod` deploys the same code against catalog `wallet360` (Free Edition has one
workspace, so environments are separated by catalog). CI (`.github/workflows/ci.yml`) runs the tests on every
push and deploys to dev when `DATABRICKS_HOST` and `DATABRICKS_TOKEN` repository secrets are set.

## 7. Demo script (about 12 minutes)

| # | File | What you show |
| --- | --- | --- |
| 1 | `demo/01_identity_before_after.sql` | 1,055 records → 403 persons; "Sita Thapa" vs "THAPA, SITA KUMARI"; evidence per match; the review queue |
| 2 | `demo/02_scd2_phone_change.sql` | after day 17: one version of W000045. Run the job (day 18): two versions, point-in-time phone on each transaction, and the R02 SIM-swap flag the same afternoon |
| 3 | `demo/03_wrong_match_reject.sql` | father/son auto-linked → false R05 flag → analyst NOT_SAME → rerun → flag gone, son keeps his ID, change data feed shows the move |
| 4 | `demo/04_quarantine_tour.sql` | reasons, a UNIT_CONFLICT row traced back to its raw file, three unit formats in one BIGINT column |
| 5 | `demo/05_late_and_duplicate_events.sql` | bronze vs silver counts, out-of-order status, lateness histogram, a past day changing, live stream vs daily view |
| 6 | `demo/06_daily_risk_report.sql` | the report, evidence per flag, highest-risk people, rules vs ground truth, tuning a threshold with no code change |
| 7 | `demo/07_delta_features.sql` | history, time travel, RESTORE after a bad update, change data feed, OPTIMIZE, liquid clustering, a CHECK constraint |
| 8 | `demo/08_pii_masking.sql` | entitlements, where masks are attached, revoke yourself → masked values, a time-limited phone-only grant |
| 9 | `demo/09_merge_vs_auto_cdc.sql` | the same table from AUTO CDC and from a hand-written MERGE: identical rows, the high-water mark you own with MERGE |
| 10 | `demo/10_optimize_vacuum.sql` | files, size, lookup/scan time and data skipping before and after OPTIMIZE and VACUUM |
| – | the dashboard | flags per day, flag rate vs baseline (the alert), top risky people, rejected rows, rule performance |

## 8. Databricks topics covered (mapped to the bootcamp repo)

| Topic | Bootcamp | Where here |
| --- | --- | --- |
| Unity Catalog: catalog, schemas, Volumes, comments | Day 1 `01_foundations` | `00_setup.py`, bundle variables |
| Auto Loader / `read_files`, rescued data, schema evolution (`addNewColumns`), `_metadata` | Day 1 `02_ingestion_autoloader` | `bronze/wallet360_bronze.sql` (D14 new field) |
| Medallion with quarantine | Day 1 `medallion_delta.sql` | bronze → silver + `wallet_txn_quarantine` → gold |
| Delta: history, time travel, MERGE, RESTORE, OPTIMIZE | Day 1 `medallion_delta.sql` | `03_identity_resolution.py` (MERGE … NOT MATCHED BY SOURCE), `demo/07` |
| Lakeflow Spark Declarative Pipelines (`pyspark.pipelines`): streaming tables, materialized views, temporary views | Day 2 | `transformations/*` |
| Expectations (warn / drop) on a typed view | Day 2 | `silver/wallet_txn.py`, `silver/customers.py` |
| AUTO CDC SCD1 and SCD2, `sequence_by` struct, `apply_as_deletes`, `track_history_except_column_list` | Day 2 | `silver/wallet_txn.py`, `silver/customers.py` |
| Asset Bundles: variables, targets, pipelines, jobs, `root_path` | Day 3 | `databricks.yml`, `resources/` |
| Lakeflow Jobs: task dependencies, parameters, task values, schedule | Day 3 | `wallet360_daily.job.yml` |
| CI/CD with GitHub Actions, pytest, hard-coded catalog guard | Day 3 | `.github/workflows/ci.yml`, `src/tests/` |
| Window functions with time-range frames (point-in-time features) | project slide | `wallet360/features.py` |
| Watermarks, `dropDuplicatesWithinWatermark`, event-time windows | project slide | `gold.wallet_velocity_live` |
| Change data feed (`table_changes`) | project slides | `silver.person_xref` audit trail |
| Liquid clustering (`CLUSTER BY` / `cluster_by`) | Day 2/3 | bronze `wallet_events`, silver `wallet_txn`, gold `fact_wallet_txn` |
| Delta CHECK constraint | Retail project slide | `silver.match_decisions` |
| Entity resolution, survivorship, review queue, idempotent reruns | Customer 360 slide | `wallet360/identity.py` |
| AI/BI dashboard + SQL alert as bundle resources | Retail project | `resources/wallet360_risk.dashboard.yml`, `resources/wallet360_flag_rate.alert.yml` |
| Column masks, entitlement table (no groups on Free Edition) | Hospital project | `wallet360/governance.py`, `demo/08` |
| Hand-written MERGE vs AUTO CDC, high-water mark, idempotent upsert | Day 2 / interview | `05_wallet_txn_merge.py`, ADR-016 |
| OPTIMIZE / VACUUM / liquid clustering with measurements | Ride-hailing project | `06_optimize_vacuum_benchmark.py`, `demo/10` |
| Model evaluation in a table (precision / recall per rule) | project slides | `wallet360/evaluation.py`, `gold.rule_performance` |

## 9. Free Edition notes

- Serverless only, one active pipeline at a time, at most 5 concurrent job tasks, one 2X-Small SQL warehouse:
  the daily job runs its six tasks one after another and the dataset is sized accordingly (about 10k transactions).
- Usage is subject to a fair-use quota; if you hit it, work resumes when the quota resets.
- No account console, so no groups: the column masks on phone and citizenship numbers check an entitlement
  table keyed on `current_user()` (`silver.pii_entitlements`, ADR-015).
- One 2X-Small SQL warehouse serves the dashboard and the alert (looked up by name in `databricks.yml`).

## 10. Troubleshooting

| Symptom | Fix |
| --- | --- |
| `ModuleNotFoundError: wallet360` in a pipeline | The pipeline `root_path` must be `../src` (it is added to `sys.path`). As a fallback, add `environment: dependencies: ["--editable ${workspace.file_path}"]` to the pipeline, as the bootcamp bundle does. |
| `CREATE CATALOG` permission error | Deploy with `--var="catalog=workspace"` (step B5). |
| The first bronze update after day 10 restarts | Expected: Auto Loader found the new `merchant_category` field (`addNewColumns`). The pipeline retries by itself; if the job task failed, use **Repair run**. |
| Gold fails with `person_master` not found | Run the full daily job: identity resolution creates it before gold runs. |
| `bundle validate` complains about the host | Replace the placeholder host in both targets of `databricks.yml` with your workspace URL. |
| Quality checks failed | Open the task output: the table lists every check with PASS/FAIL and details. |
| `mask_phone` / `mask_citizenship` not found in a pipeline | Run `wallet360_setup` once (it creates the functions), then rerun. |
| Phones appear as `*******567` in identity matching, flags disappear | The job owner lost their entitlement: re-run `wallet360_setup` (or the restore step in `demo/08`). |
| Dashboard pages "Rule performance" / "Table maintenance" are empty | They read tables written by `04_quality_checks` and the benchmark job: run those once. |
| `bundle validate` cannot find the warehouse | Change the `warehouse_id` lookup name in `databricks.yml` to your warehouse's name. |
| "MERGE twin = AUTO CDC" check fails after a reset | Run `99_reset.py` (it drops `wallet_txn_merge` and its state) before full-refreshing bronze. |
| `wallet_velocity_live` rejects `dropDuplicatesWithinWatermark` | Your pipeline channel is older; in `features.live_p2p_velocity` use `.dropDuplicates(["txn_id", "event_ts"])` after the watermark instead. |

## 11. Interview preparation

[docs/interview_notes.md](docs/interview_notes.md) has the pitch, answers to both headline questions and
13 follow-ups. Design choices are recorded in [docs/decisions.md](docs/decisions.md); the source formats, unit
contract and data-quality rules are in [docs/data_contract.md](docs/data_contract.md).

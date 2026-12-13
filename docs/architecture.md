# Architecture

```mermaid
flowchart TB
  subgraph Landing["Landing · UC Volume <catalog>.landing.files"]
    S[staging/releases/day_NN<br/>generated data] -->|02_release_files<br/>one day per run| I[incoming/]
  end
  subgraph Bronze["Bronze pipeline · Auto Loader (read_files), all STRING, nothing dropped"]
    BE[wallet_events]:::t
    BW[wallet_customers]:::t
    BB[bank_customers]:::t
    BK[kyc_records]:::t
    BL[bank_links]:::t
  end
  subgraph Silver["Silver pipeline · expectations, quarantine, AUTO CDC"]
    TX[wallet_txn<br/>SCD1 by txn_id]:::t
    Q[wallet_txn_quarantine<br/>reason codes]:::q
    DW[dim_wallet_customer<br/>SCD2]:::t
    DB[dim_bank_customer<br/>SCD2]:::t
    KR[kyc_record · bank_link<br/>SCD1]:::t
    RL[refund_link<br/>MV]:::t
  end
  subgraph Identity["Job task · 03_identity_resolution (MERGE)"]
    XR[person_xref]:::t
    PM[person_master]:::t
    RQ[match_review_queue]:::q
    MD[(match_decisions<br/>analysts)]
  end
  subgraph Twin["Job task · 05_wallet_txn_merge (hand-written MERGE)"]
    TM[wallet_txn_merge<br/>+ high-water mark]:::t
  end
  subgraph Gold["Gold pipeline · materialized views + one streaming table"]
    F[fact_wallet_txn<br/>point-in-time]:::t
    V[customer_velocity]:::t
    RF[risk_flags R01-R07]:::t
    DR[daily_risk_summary]:::g
    PR[person_risk_profile]:::t
    LV[wallet_velocity_live<br/>watermark 2h]:::t
    FR[daily_flag_rate]:::g
  end
  subgraph Serve["Serving · governance"]
    QC[04_quality_checks<br/>rule_performance]:::g
    DASH[AI/BI dashboard]:::g
    AL[SQL alert<br/>flag rate jump]:::q
    EN[(pii_entitlements<br/>column masks)]
  end
  I --> BE & BW & BB & BK & BL
  BE --> TX & Q
  BW --> DW
  BB --> DB
  BK & BL --> KR
  TX --> RL
  DW & DB & KR --> XR
  MD --> XR
  XR --> PM & RQ
  TX & DW & XR --> F --> V & RF
  RL & PM --> RF --> DR & PR
  BE --> LV
  BE --> TM
  TX -. must be equal .- TM
  DR --> FR --> AL
  RF --> QC
  DR & PR & FR & QC --> DASH
  EN -. masks phone / citizenship_no .-> DW & DB & KR & PM & PR
  classDef t fill:#eef,stroke:#88a
  classDef q fill:#fef3e0,stroke:#d9a13b
  classDef g fill:#e3f2e3,stroke:#5a9a5a
```

## Job: `wallet360_daily_risk`

`release_files → bronze → silver → (identity_resolution → gold) ∥ wallet_txn_merge → quality_checks`.
Pipelines run strictly one after another (Free Edition allows one active pipeline at a time); the MERGE twin, a
notebook, runs beside identity resolution and gold (well under the 5 concurrent tasks allowed).

Other resources in the bundle: job `wallet360_maintenance_benchmark` (on demand, OPTIMIZE / VACUUM numbers),
dashboard `wallet360_risk_dashboard` (published without embedded credentials, so masks apply per viewer), and
alert `wallet360_flag_rate_jump` (07:30 Nepal time on `gold.daily_flag_rate`).

## Personal data

`phone` / `wallet_phone` and `citizenship_no` are masked in `silver.dim_wallet_customer`, `dim_bank_customer`,
`kyc_record`, `person_master`, `identity_records` (and so `match_review_queue`), `gold.fact_wallet_txn` and
`gold.person_risk_profile`. Mask functions `silver.mask_phone` / `silver.mask_citizenship` show raw values only to
principals in `silver.pii_entitlements` (ADR-015).

## Why identity resolution is a job task and not a pipeline

It needs (a) analyst decisions from a table people write to, (b) stable person IDs that depend on the previous
run, and (c) a MERGE that only writes real changes so the change data feed is an audit trail. Those are
stateful, imperative steps; a declarative pipeline recomputes from inputs. Everything before and after it is
declarative.

## Unity Catalog layout

| Schema | Tables |
| --- | --- |
| `landing` | Volume `files` (`staging/`, `incoming/`), `release_log` |
| `bronze` | `wallet_events`, `wallet_customers`, `bank_customers`, `kyc_records`, `bank_links`, `merchants`, `bronze_load_summary`, `bronze_duplicate_events` |
| `silver` | `wallet_txn`, `wallet_txn_quarantine`, `dim_wallet_customer`, `dim_bank_customer`, `kyc_record`, `bank_link`, `merchant`, `refund_link` (pipeline) · `person_xref`, `person_master`, `identity_records`, `match_candidates`, `match_review_queue` (view), `match_decisions`, `risk_rule_config`, `identity_run_log`, `wallet_txn_merge`, `wallet_txn_merge_state` (job) · `pii_entitlements` + functions `mask_phone`, `mask_citizenship`, `has_pii_access` (setup) |
| `gold` | `fact_wallet_txn`, `customer_velocity`, `risk_flags`, `daily_risk_summary`, `daily_flag_rate`, `person_risk_profile`, `dq_daily_summary`, `wallet_velocity_live` (pipeline) · `rule_performance`, `rule_performance_history` (quality checks) · `maintenance_benchmark` (benchmark job) |

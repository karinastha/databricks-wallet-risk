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
  subgraph Gold["Gold pipeline · materialized views + one streaming table"]
    F[fact_wallet_txn<br/>point-in-time]:::t
    V[customer_velocity]:::t
    RF[risk_flags R01-R07]:::t
    DR[daily_risk_summary]:::g
    PR[person_risk_profile]:::t
    LV[wallet_velocity_live<br/>watermark 2h]:::t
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
  classDef t fill:#eef,stroke:#88a
  classDef q fill:#fef3e0,stroke:#d9a13b
  classDef g fill:#e3f2e3,stroke:#5a9a5a
```

## Job: `wallet360_daily_risk`

`release_files → bronze → silver → identity_resolution → gold → quality_checks`, strictly one after another
(Free Edition allows one active pipeline at a time and 5 concurrent job tasks).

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
| `silver` | `wallet_txn`, `wallet_txn_quarantine`, `dim_wallet_customer`, `dim_bank_customer`, `kyc_record`, `bank_link`, `merchant`, `refund_link` (pipeline) · `person_xref`, `person_master`, `identity_records`, `match_candidates`, `match_review_queue` (view), `match_decisions`, `risk_rule_config`, `identity_run_log` (job) |
| `gold` | `fact_wallet_txn`, `customer_velocity`, `risk_flags`, `daily_risk_summary`, `person_risk_profile`, `dq_daily_summary`, `wallet_velocity_live` |

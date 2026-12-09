# Data contract

## Sources (no shared ID between the three identity systems)

| Feed | Format | Key | Notes |
| --- | --- | --- | --- |
| Wallet events | JSON lines, `incoming/events/arrival_date=YYYY-MM-DD/` | `event_id` (event), `txn_id` (transaction) | A transaction emits `INITIATED` then `SUCCESS`/`FAILED`. At-least-once delivery. |
| Wallet customers | CSV, daily | `wallet_account_id` | Full row per change, `op` = `UPSERT`/`DELETE`, `updated_at` UTC. MIN-KYC wallets have no DOB. |
| Bank customers (CIF) | CSV, daily | `cif_id` | Name split in first/middle/last; phone often `+977-`; citizenship number. |
| Agent KYC | JSON lines, daily | `kyc_ref` | Name as on the document (`LAST, FIRST MIDDLE`), DOB `dd/mm/yyyy`, citizenship with `-`, `/` or nothing; sometimes `linked_wallet_account_id`. |
| Bank links | CSV, daily | `link_id` | Wallet ↔ CIF link created when a customer links a bank account. |
| Merchants | CSV, day 1 | `merchant_id` | Reference data. |

## Amount units (paisa vs rupees)

Stored as `amount_paisa BIGINT` (exact). `amount_npr DECIMAL(18,2)` is derived. Never DOUBLE for money.

| `source_system` | `amount` sent as | `amount_unit` | Rule |
| --- | --- | --- | --- |
| `wallet_app_v2` | integer paisa, e.g. `125050` | `PAISA` | `amount_paisa = amount` |
| `partner_api` | rupee string, e.g. `"1,250.50"` | `NPR` | strip commas, × 100, round |
| `legacy_ussd` | rupees, e.g. `1250.5` | missing | unit inferred from this contract (`NPR`), `unit_inferred = true` |
| any | `PAISA` with a decimal value | `PAISA` | quarantine `UNIT_CONFLICT` |
| unknown source | any | missing | quarantine `UNKNOWN_UNIT` |

The unit is never guessed from the size of the number.

## Timestamps

| Source | Example | Meaning |
| --- | --- | --- |
| `wallet_app_v2` | `2026-11-12T21:30:05+05:45` | offset given |
| `partner_api` | `2026-11-12T15:45:05Z` | UTC |
| `legacy_ussd` | `2026-11-12 21:30:05` | no offset: by contract Nepal time (Asia/Kathmandu) |

Stored as UTC `event_ts`. Reports use the **Nepal calendar day** (`risk_date`, `event_date_npt`).

## Data-quality rules (silver)

A row failing any rule goes to `silver.wallet_txn_quarantine` with every failed rule in `dq_failures` and the
first one (priority order below) in `primary_reason`. A NULL result counts as a failure.

| Rule | Must be true |
| --- | --- |
| `PARSE_ERROR` | `event_id` and `txn_id` present (malformed JSON lines have neither) |
| `NULL_WALLET` | `wallet_account_id` present |
| `BAD_TIMESTAMP` | parsable and not later than its own ingestion time + 10 minutes |
| `UNKNOWN_EVENT_TYPE` | one of TOPUP, P2P_TRANSFER, MERCHANT_PAYMENT, WITHDRAWAL, REFUND |
| `UNKNOWN_UNIT` | unit given or known from the source contract |
| `UNIT_CONFLICT` | not `PAISA` with a decimal value |
| `UNPARSEABLE_AMOUNT` | amount parses in its unit |
| `NON_POSITIVE_AMOUNT` | amount > 0 |
| `REFUND_WITHOUT_REF` | a refund names its original transaction |

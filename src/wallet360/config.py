"""Shared constants. Thresholds here are defaults; the pipeline reads live values from risk_rule_config."""

NEPAL_TZ = "Asia/Kathmandu"

# Unit contract: which unit each source system sends when amount_unit is missing (docs/data_contract.md).
UNIT_BY_SOURCE = {"wallet_app_v2": "PAISA", "partner_api": "NPR", "legacy_ussd": "NPR"}

EVENT_TYPES = ["TOPUP", "P2P_TRANSFER", "MERCHANT_PAYMENT", "WITHDRAWAL", "REFUND"]
OUTGOING_TYPES = ["P2P_TRANSFER", "MERCHANT_PAYMENT", "WITHDRAWAL"]

# Nepali middle names / honorific tokens that are dropped before name comparison.
MIDDLE_NAME_TOKENS = ["bahadur", "bdr", "prasad", "kumar", "kumari", "maya", "devi"]

# Identity-resolution scoring (see docs/decisions.md, ADR-006).
MATCH_WEIGHTS = {
    "citizenship": 60, "phone": 50, "email": 40, "dob": 15, "dob_conflict": -40,
    "name_max": 30, "name_low_penalty": -20,
}
AUTO_MATCH_SCORE = 80
REVIEW_SCORE = 50
HOT_KEY_LIMIT = 50  # a blocking key shared by more records than this is ignored (e.g. a call-centre phone)

# Default fraud-rule parameters. Illustrative values for a portfolio project, not regulatory limits.
DEFAULT_RULE_CONFIG = {
    "R01_VELOCITY_BURST": {"max_p2p_per_hour": 10},
    "R02_SIM_SWAP": {"min_amount_npr": 50000, "hours_after_change": 24},
    "R03_STRUCTURING": {"band_low_npr": 90000, "band_high_npr": 100000, "min_count_24h": 4},
    "R04_REFUND_ABUSE": {"min_count_7d": 3, "min_amount_7d_npr": 10000},
    "R05_MULTI_ACCOUNT": {"min_wallets": 3},
    "R06_LIMIT_SPLITTING": {"min_daily_limit_npr": 25000, "full_daily_limit_npr": 500000},
    "R07_MULE_FAN_IN": {"min_distinct_senders_24h": 8},
}

RULE_SEVERITY = {
    "R01_VELOCITY_BURST": "MEDIUM", "R02_SIM_SWAP": "HIGH", "R03_STRUCTURING": "HIGH",
    "R04_REFUND_ABUSE": "MEDIUM", "R05_MULTI_ACCOUNT": "MEDIUM", "R06_LIMIT_SPLITTING": "HIGH",
    "R07_MULE_FAN_IN": "HIGH",
}

REFUND_GRACE_HOURS = 72


def rule_config_from_rows(rows) -> dict:
    """Build {rule_id: {param: value}} from risk_rule_config rows (rule_id, param, value), over the defaults."""
    cfg = {k: dict(v) for k, v in DEFAULT_RULE_CONFIG.items()}
    for row in rows:
        cfg.setdefault(row["rule_id"], {})[row["param"]] = float(row["value"])
    return cfg

# Alert on the daily EVENT flag rate (gold.daily_flag_rate, SQL alert "flag rate jump"): fire when the day's rate is
# at least `ratio` x the mean of the previous `baseline_days` days AND at least `min_delta` above it, on a day with
# at least `min_txns` transactions. Both conditions: a ratio alone is noisy when the baseline is near zero.
FLAG_RATE_ALERT = {"ratio": 3.0, "min_delta": 0.005, "baseline_days": 7, "min_txns": 100}

# Columns holding personal data, and the Unity Catalog mask function applied to each (wallet360/governance.py).
PII_MASKS = {"phone": "mask_phone", "wallet_phone": "mask_phone", "citizenship_no": "mask_citizenship"}

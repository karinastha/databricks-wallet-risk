import csv
import json
import os

from data_generator.generate import generate


def test_generator_is_deterministic(tmp_path, data_dir):
    s1 = json.load(open(os.path.join(data_dir, "_truth", "summary.json")))
    s2 = generate(str(tmp_path), seed=42)
    assert s1 == s2


def test_every_rule_has_planted_fraud(data_dir):
    s = json.load(open(os.path.join(data_dir, "_truth", "summary.json")))
    assert set(s["planted_flags"]) == {f"R0{i}_{n}" for i, n in [
        (1, "VELOCITY_BURST"), (2, "SIM_SWAP"), (3, "STRUCTURING"), (4, "REFUND_ABUSE"),
        (5, "MULTI_ACCOUNT"), (6, "LIMIT_SPLITTING"), (7, "MULE_FAN_IN")]}
    assert all(v >= 3 for v in s["planted_flags"].values())


def test_releases_cover_31_arrival_days(data_dir):
    days = sorted(os.listdir(os.path.join(data_dir, "releases")))
    assert days[0] == "day_01" and days[-1] == "day_31" and len(days) == 31


def test_three_sources_share_no_id_column(data_dir):
    rel = os.path.join(data_dir, "releases", "day_01")
    w = next(csv.reader(open(os.path.join(rel, "wallet_customers", os.listdir(os.path.join(rel, "wallet_customers"))[0]))))
    b = next(csv.reader(open(os.path.join(rel, "bank_customers", os.listdir(os.path.join(rel, "bank_customers"))[0]))))
    assert not ({"wallet_account_id", "cif_id"} & set(w) & set(b))

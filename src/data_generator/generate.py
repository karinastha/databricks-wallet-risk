"""
Synthetic data generator for Wallet Risk 360.

Builds a fictional population of ~400 people with wallet accounts, bank (CIF) records and agent KYC
records that share NO common ID, plus a month of wallet events (Nov 2026). Data-quality defects and fraud
patterns are planted on purpose, and every planted case is written to a ground-truth folder so the
pipeline can be scored, not just eyeballed.

Only the Python standard library is used, so the same file runs:
  * on your laptop:          python src/data_generator/generate.py --out data
  * inside Databricks:       see src/notebooks/01_generate_data.py (writes straight into a UC Volume)

Output layout (one folder per arrival day; a "release" = what lands that day):
  <out>/releases/day_01/events/arrival_date=2026-11-01/events_20261101.json
  <out>/releases/day_01/wallet_customers/wallet_customers_20261101.csv
  <out>/releases/day_01/bank_customers/bank_customers_20261101.csv
  <out>/releases/day_01/kyc_records/kyc_records_20261101.json
  <out>/releases/day_01/bank_links/bank_links_20261101.csv
  <out>/releases/day_01/merchants/merchants_20261101.csv
  ...
  <out>/releases/day_31/...            (late catch-up batch, arrival 2026-12-01)
  <out>/_truth/*.csv, summary.json      (never ingested by the pipeline)
"""
from __future__ import annotations

import argparse
import csv
import json
import math
import os
import random
from datetime import date, datetime, timedelta, timezone

try:  # package import (Databricks notebook / python -m)
    from .names import (CITIES, CITY_WEIGHTS, EMAIL_DOMAINS, FEMALE_FIRST, FEMALE_MIDDLE, MALE_FIRST,
                        MALE_MIDDLE, MERCHANT_TYPES, MERCHANT_WORDS, PHONE_PREFIXES, SURNAMES,
                        TRANSLITERATION)
except ImportError:  # plain script
    from names import (CITIES, CITY_WEIGHTS, EMAIL_DOMAINS, FEMALE_FIRST, FEMALE_MIDDLE, MALE_FIRST,
                       MALE_MIDDLE, MERCHANT_TYPES, MERCHANT_WORDS, PHONE_PREFIXES, SURNAMES,
                       TRANSLITERATION)

UTC = timezone.utc
NPT = timezone(timedelta(hours=5, minutes=45))  # Nepal time, UTC+05:45

DEFAULTS = {
    "seed": 42,
    "n_persons": 400,
    "start_date": "2026-11-01",
    "days": 30,
}

# Illustrative limits used to plant scenarios. The pipeline reads its thresholds from
# risk_rule_config; these values are NOT real regulatory limits.
MIN_DAILY_LIMIT = 25_000
FULL_DAILY_LIMIT = 500_000


class WalletDataGenerator:
    def __init__(self, seed: int = 42, n_persons: int = 400, start_date: str = "2026-11-01", days: int = 30):
        self.r = random.Random(seed)
        self.n_persons = n_persons
        self.start = date.fromisoformat(start_date)
        self.days = days
        self.end = self.start + timedelta(days=days - 1)          # last event day (2026-11-30)
        self.catchup = self.end + timedelta(days=1)               # late catch-up arrival (2026-12-01)

        self.persons: list[dict] = []
        self.wallets: dict[str, dict] = {}
        self.cifs: dict[str, dict] = {}
        self.used_phones: set[str] = set()
        self.counters = {"wallet": 0, "cif": 1_000_000, "kyc": 0, "link": 0, "txn": 0}

        # rows by arrival date
        self.wallet_rows: list[tuple[date, dict]] = []
        self.bank_rows: list[tuple[date, dict]] = []
        self.kyc_rows: list[tuple[date, dict]] = []
        self.link_rows: list[tuple[date, dict]] = []
        self.merchants: list[dict] = []

        self.txns: list[dict] = []
        self.events: list[tuple[date, object]] = []  # (arrival_date, dict | raw str for malformed lines)

        # ground truth
        self.truth_records: list[dict] = []   # source_key -> true person
        self.truth_flags: list[dict] = []     # planted fraud (expected rule hits)
        self.truth_defects: list[dict] = []   # planted data defects
        self.truth_cases: list[dict] = []     # identity cases (family phone, same name, wrong match ...)

    # ------------------------------------------------------------------ helpers
    def _id(self, kind: str) -> str:
        self.counters[kind] += 1
        n = self.counters[kind]
        return {"wallet": f"W{n:06d}", "cif": f"CIF{n:07d}", "kyc": f"KYC-{n:06d}",
                "link": f"LNK{n:06d}", "txn": f"TXN{n:010d}"}[kind]

    def _event_id(self) -> str:
        return "EV" + format(self.r.getrandbits(56), "014x")

    def _phone(self) -> str:
        while True:
            p = self.r.choice(PHONE_PREFIXES) + f"{self.r.randint(0, 9_999_999):07d}"
            if p not in self.used_phones:
                self.used_phones.add(p)
                return p

    def _phone_fmt(self, p: str) -> str:
        style = self.r.choices(range(5), weights=[45, 20, 15, 12, 8])[0]
        return [p, f"+977-{p}", f"{p[:3]}-{p[3:]}", f"+977 {p[:3]} {p[3:6]} {p[6:]}", f"977{p}"][style]

    def _npt(self, d: date, hh: int, mm: int, ss: int = 0) -> datetime:
        """A Nepal local time on day d, returned as an aware UTC datetime."""
        return datetime(d.year, d.month, d.day, hh, mm, ss, tzinfo=NPT).astimezone(UTC)

    def _random_time(self, d: date) -> datetime:
        hh = self.r.choices(range(6, 23), weights=[2, 4, 6, 7, 7, 7, 8, 7, 6, 6, 7, 8, 9, 9, 7, 5, 3])[0]
        return self._npt(d, hh, self.r.randint(0, 59), self.r.randint(0, 59))

    @staticmethod
    def _npt_date(ts: datetime) -> date:
        return ts.astimezone(NPT).date()

    def _iso_z(self, ts: datetime) -> str:
        return ts.astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")

    def _poisson(self, lam: float) -> int:
        L, k, p = math.exp(-lam), 0, 1.0
        while True:
            k += 1
            p *= self.r.random()
            if p <= L:
                return k - 1

    def _lognormal(self, median: float, sigma: float, lo: float, hi: float) -> float:
        return round(min(hi, max(lo, self.r.lognormvariate(math.log(median), sigma))), 2)

    # ------------------------------------------------------------------ people and source records
    def _new_person(self, role: str, gender=None, first=None, middle=None, last=None, city=None, dob=None) -> dict:
        r = self.r
        g = gender or r.choice("MF")
        first = first or r.choice(MALE_FIRST if g == "M" else FEMALE_FIRST)
        middle = middle if middle is not None else r.choice(MALE_MIDDLE if g == "M" else FEMALE_MIDDLE)
        last = last or r.choice(SURNAMES)
        if city is None:
            city, dcode = r.choices(CITIES, weights=CITY_WEIGHTS)[0]
        else:
            dcode = dict(CITIES)[city]
        dob = dob or date(r.randint(1962, 2004), r.randint(1, 12), r.randint(1, 28))
        email = None
        if r.random() < 0.7:
            email = f"{first.lower()}.{last.lower().replace('.', '')}{r.randint(1, 999)}@{r.choice(EMAIL_DOMAINS)}"
        p = {
            "true_person_id": f"T{len(self.persons) + 1:04d}", "role": role, "gender": g,
            "first": first, "middle": middle, "last": last, "city": city, "dob": dob,
            "phone": self._phone(), "email": email,
            "citizenship": f"{dcode:02d}-{r.randint(1, 9):02d}-{r.randint(60, 80)}-{r.randint(10000, 99999)}",
            "wallets": [], "cif": None, "kyc": None,
        }
        self.persons.append(p)
        return p

    def _wallet_name(self, p: dict, variant: bool = False) -> str:
        r = self.r
        first, last = p["first"], p["last"]
        if variant or r.random() < 0.06:
            if r.random() < 0.5:
                first = TRANSLITERATION.get(first, first)
            else:
                last = TRANSLITERATION.get(last, last)
        style = r.choices(range(4), weights=[60, 10, 20, 10])[0]
        if style == 2 and p["middle"]:
            return f"{first} {p['middle']} {last}"
        if style == 1:
            return f"{first} {last}".lower()
        if style == 3:
            return f"{first} {last}".upper()
        return f"{first} {last}"

    def add_wallet(self, p: dict, registered_at: datetime, kyc_level: str, phone=None, email="__person__",
                   name=None, lam=None) -> str:
        wid = self._id("wallet")
        phone = phone or p["phone"]
        email = p["email"] if email == "__person__" else email
        row = {
            "wallet_account_id": wid, "full_name": name or self._wallet_name(p),
            "phone": self._phone_fmt(phone), "email": email,
            "dob": p["dob"].isoformat() if kyc_level == "FULL" else None,  # MIN KYC wallets do not collect DOB
            "kyc_level": kyc_level, "city": p["city"], "op": "UPSERT", "updated_at": self._iso_z(registered_at),
        }
        reg_day = self._npt_date(registered_at)
        # Existing customers arrive in the day-1 full extract; new registrations arrive the NEXT day (D13).
        arrival = self.start if reg_day < self.start else min(reg_day + timedelta(days=1), self.catchup)
        self.wallet_rows.append((arrival, row))
        self.wallets[wid] = {
            "id": wid, "person": p, "row": dict(row), "phone": phone, "registered_at": registered_at,
            "closed_on": None, "kyc_level": kyc_level, "friends": [], "device": f"DEV-{self.r.getrandbits(32):08x}",
            "lam": lam if lam is not None else self.r.uniform(0.3, 1.4), "paid": set(), "skip_days": set(),
        }
        p["wallets"].append(wid)
        self.truth_records.append({"source_key": f"WALLET:{wid}", "true_person_id": p["true_person_id"], "role": p["role"]})
        return wid

    def add_cif(self, p: dict, phone=None, email="__person__") -> str:
        r = self.r
        cif = self._id("cif")
        phone = phone or p["phone"]
        email = p["email"] if email == "__person__" else email
        row = {
            "cif_id": cif, "first_name": p["first"], "middle_name": p["middle"] or None,
            "last_name": p["last"].upper() if r.random() < 0.3 else p["last"],
            "mobile_no": f"+977-{phone}" if r.random() < 0.7 else phone,
            "email": email.upper() if (email and r.random() < 0.2) else email,
            "dob": p["dob"].isoformat(), "citizenship_no": p["citizenship"], "address_city": p["city"],
            "branch_code": f"BR{r.randint(1, 40):03d}", "op": "UPSERT",
            "updated_at": self._iso_z(datetime(2025, r.randint(1, 12), r.randint(1, 28), 6, 0, tzinfo=UTC)),
        }
        self.bank_rows.append((self.start, row))
        self.cifs[cif] = {"id": cif, "person": p, "row": dict(row)}
        p["cif"] = cif
        self.truth_records.append({"source_key": f"BANK:{cif}", "true_person_id": p["true_person_id"], "role": p["role"]})
        return cif

    def add_kyc(self, p: dict, linked_wallet=None, phone=None, arrival=None, verified_at=None) -> str:
        r = self.r
        kid = self._id("kyc")
        phone = phone or p["phone"]
        cit = p["citizenship"]
        cit = r.choice([cit, cit.replace("-", ""), cit.replace("-", "/")])
        name = f"{p['last'].upper()}, {p['first'].upper()}" + (f" {p['middle'].upper()}" if p["middle"] else "")
        verified_at = verified_at or datetime(2026, r.randint(1, 10), r.randint(1, 28), 5, 0, tzinfo=UTC)
        row = {
            "kyc_ref": kid, "name_on_document": name, "phone": f"{phone[:3]} {phone[3:6]} {phone[6:]}",
            "citizenship_no": cit, "dob": p["dob"].strftime("%d/%m/%Y"), "district": p["city"],
            "linked_wallet_account_id": linked_wallet, "agent_id": f"AGT{r.randint(1, 60):03d}",
            "verified_at": self._iso_z(verified_at),
        }
        self.kyc_rows.append((arrival or self.start, row))
        p["kyc"] = kid
        self.truth_records.append({"source_key": f"KYC:{kid}", "true_person_id": p["true_person_id"], "role": p["role"]})
        return kid

    def add_link(self, wid: str, cif: str, arrival=None, updated_at=None) -> str:
        lid = self._id("link")
        updated_at = updated_at or self.wallets[wid]["registered_at"] + timedelta(hours=2)
        row = {"link_id": lid, "wallet_account_id": wid, "cif_id": cif,
               "bank_account_no": f"0{self.r.randint(10, 99)}0{self.r.randint(10**9, 10**10 - 1)}",
               "link_status": "ACTIVE", "updated_at": self._iso_z(updated_at)}
        reg_day = self._npt_date(self.wallets[wid]["registered_at"])
        self.link_rows.append((arrival or (self.start if reg_day < self.start else min(reg_day + timedelta(days=1), self.catchup)), row))
        return lid

    def wallet_change(self, wid: str, at: datetime, arrival: date | None = None, **changes) -> dict:
        w = self.wallets[wid]
        row = dict(w["row"])
        row.update(changes)
        row["updated_at"] = self._iso_z(at)
        if "phone_raw" in row:
            del row["phone_raw"]
        w["row"] = dict(row)
        self.wallet_rows.append((arrival or self._npt_date(at), row))
        return row

    # ------------------------------------------------------------------ population
    def build_population(self):
        r = self.r
        n = self.n_persons
        idx = list(range(n))
        special_fixed = {41: "F2_SIM_SWAP_DEMO", 76: "C_OOO"}
        pool = [i for i in idx if i not in special_fixed]
        r.shuffle(pool)
        plan = [("F2_SIM_SWAP", 3), ("F1_VELOCITY", 6), ("F3_STRUCTURING", 4), ("F4_REFUND_ABUSE", 5),
                ("F5_MULTI_ACCOUNT", 6), ("F6_LIMIT_SPLITTING", 5), ("F7_MULE", 3), ("LEGIT_TWO_WALLETS", 8),
                ("FAMILY_PHONE_A", 4), ("FAMILY_PHONE_B", 4), ("SAME_NAME_RAM", 3), ("SAME_NAME_SUNITA", 3),
                ("WRONG_MATCH_FATHER", 1), ("WRONG_MATCH_SON", 1), ("NEAR_VELOCITY", 5),
                ("NEAR_STRUCTURING", 3), ("PHONE_CHANGE_LEGIT", 3), ("NEW_REGISTRATION", 40),
                ("KYC_UPGRADE", 30), ("NOOP_RESEND", 20), ("CLOSED", 3)]
        roles = dict(special_fixed)
        pos = 0
        for role, k in plan:
            for i in pool[pos:pos + k]:
                roles[i] = role
            pos += k
        family_a = [i for i in idx if roles.get(i) == "FAMILY_PHONE_A"]
        family_b = [i for i in idx if roles.get(i) == "FAMILY_PHONE_B"]
        father = next(i for i in idx if roles.get(i) == "WRONG_MATCH_FATHER")

        before = lambda: datetime(2026, r.randint(1, 10), r.randint(1, 28), r.randint(3, 15), r.randint(0, 59), tzinfo=UTC)
        persons_by_idx = {}
        for i in idx:
            role = roles.get(i, "NORMAL")
            kw = {}
            if role == "F2_SIM_SWAP_DEMO":
                kw = dict(gender="F", first="Sita", middle="Kumari", last="Thapa", city="Kathmandu")
            elif role == "SAME_NAME_RAM":
                kw = dict(gender="M", first="Ram", middle="Bahadur", last="Thapa", city="Kathmandu")
            elif role == "SAME_NAME_SUNITA":
                kw = dict(gender="F", first="Sunita", middle="", last="Shrestha", city="Pokhara")
            elif role == "WRONG_MATCH_FATHER":
                kw = dict(gender="M", first="Hari", middle="Bahadur", last="Shrestha", city="Lalitpur",
                          dob=date(1968, 4, 12))
            elif role == "WRONG_MATCH_SON":
                kw = dict(gender="M", first="Hari", middle="Prasad", last="Shrestha", city="Lalitpur",
                          dob=date(2001, 9, 3))
            elif role == "FAMILY_PHONE_B":
                partner = persons_by_idx.get(family_a[family_b.index(i)])
                if partner:
                    kw = dict(gender="F" if partner["gender"] == "M" else "M", last=partner["last"], city=partner["city"])
            persons_by_idx[i] = self._new_person(role, **kw)

        # ---- wallets, CIFs, KYC, links per person
        for i in idx:
            p = persons_by_idx[i]
            role = p["role"]
            kyc_level = "FULL" if role in ("F2_SIM_SWAP_DEMO", "F2_SIM_SWAP", "F3_STRUCTURING", "F7_MULE",
                                           "LEGIT_TWO_WALLETS", "NEAR_STRUCTURING") else \
                        "MIN" if role in ("F5_MULTI_ACCOUNT", "F6_LIMIT_SPLITTING", "WRONG_MATCH_FATHER",
                                          "WRONG_MATCH_SON", "KYC_UPGRADE") else \
                        ("FULL" if r.random() < 0.45 else "MIN")
            reg = before()
            if role == "NEW_REGISTRATION":
                d = self.start + timedelta(days=r.randint(2, 24))
                reg = self._random_time(d)
            has_bank = role not in ("WRONG_MATCH_FATHER",) and (
                role in ("F2_SIM_SWAP_DEMO", "F2_SIM_SWAP", "F3_STRUCTURING", "F5_MULTI_ACCOUNT", "F6_LIMIT_SPLITTING",
                         "F7_MULE", "LEGIT_TWO_WALLETS", "WRONG_MATCH_SON", "FAMILY_PHONE_A", "FAMILY_PHONE_B",
                         "SAME_NAME_RAM", "SAME_NAME_SUNITA") or r.random() < 0.85)
            lam = {"F5_MULTI_ACCOUNT": 0.15, "WRONG_MATCH_SON": 0.2, "WRONG_MATCH_FATHER": 0.2,
                   "F6_LIMIT_SPLITTING": 0.2}.get(role)

            if role == "FAMILY_PHONE_B":
                # Spouse registers a wallet on the partner's phone, no email. Same phone, different person.
                partner = persons_by_idx[family_a[family_b.index(i)]]
                w = self.add_wallet(p, reg, kyc_level, phone=partner["phone"], email=None, lam=lam)
                self.add_cif(p)
                self.truth_cases.append({"case": "FAMILY_SHARED_PHONE", "source_key": f"WALLET:{w}",
                                         "other_true_person_id": partner["true_person_id"],
                                         "expected": "NOT merged with partner (REVIEW or no match)"})
                continue
            if role == "WRONG_MATCH_FATHER":
                continue  # created together with the son below
            if role == "WRONG_MATCH_SON":
                fam_email = f"shrestha.family{r.randint(10, 99)}@gmail.com"
                p["email"] = fam_email
                fa = persons_by_idx[father]
                fa["email"] = fam_email
                w1 = self.add_wallet(p, reg, "MIN", lam=lam)
                w2 = self.add_wallet(p, reg + timedelta(days=40), "MIN", name="Hari Shrestha", lam=lam)
                cif = self.add_cif(p)
                self.add_link(w1, cif)
                self.add_link(w2, cif)
                wf = self.add_wallet(fa, before(), "MIN", phone=p["phone"], email=fam_email,
                                     name="Hari Bahadur Shrestha", lam=0.2)
                self.truth_cases.append({"case": "WRONG_MATCH_DEMO", "source_key": f"WALLET:{wf}",
                                         "other_true_person_id": p["true_person_id"],
                                         "expected": "AUTO-merged with son (shared phone+email, MIN wallet has no DOB) -> reject in review"})
                self.truth_flags.append({"rule_id": "R05_MULTI_ACCOUNT", "true_person_id": p["true_person_id"],
                                         "wallet_account_id": "", "planted_as": "FALSE_POSITIVE_UNTIL_REJECTED",
                                         "note": "father's wallet wrongly linked; flag must disappear after NOT_SAME decision"})
                continue

            if role == "F6_LIMIT_SPLITTING":
                # Wallet A on a second SIM, linked by the KYC agent; wallet B on the bank phone (matched by phone+name).
                wa = self.add_wallet(p, reg, "MIN", phone=self._phone(), email=None, lam=lam)
                wb = self.add_wallet(p, reg + timedelta(days=20), "MIN", email=None, name=self._wallet_name(p, variant=False), lam=lam)
                self.add_cif(p)
                self.add_kyc(p, linked_wallet=wa, phone=self.wallets[wa]["phone"])
                continue

            w = self.add_wallet(p, reg, kyc_level, lam=lam)
            cif = self.add_cif(p) if has_bank else None
            force_kyc_link = role in ("F2_SIM_SWAP_DEMO", "F2_SIM_SWAP", "PHONE_CHANGE_LEGIT")
            if force_kyc_link or r.random() < 0.7:
                linked = w if (force_kyc_link or r.random() < 0.6) else None
                arrival = None
                ver = None
                if role == "NEW_REGISTRATION":
                    arrival = min(self._npt_date(reg) + timedelta(days=1), self.catchup)
                    ver = reg + timedelta(hours=1)
                self.add_kyc(p, linked_wallet=linked, arrival=arrival, verified_at=ver)
            if role == "F5_MULTI_ACCOUNT":
                self.add_link(w, cif)
                for k in range(r.choice([2, 3])):  # 3-4 wallets in total, burner SIMs, name variants
                    wx = self.add_wallet(p, before() if r.random() < 0.6 else self._random_time(self.start + timedelta(days=r.randint(1, 15))),
                                         "MIN", phone=self._phone(), email=None, name=self._wallet_name(p, variant=k == 0), lam=lam)
                    self.add_link(wx, cif)
                self.truth_flags.append({"rule_id": "R05_MULTI_ACCOUNT", "true_person_id": p["true_person_id"],
                                         "wallet_account_id": "", "planted_as": "FRAUD", "note": f"{len(p['wallets'])} wallets, one cash-out CIF"})
            elif role in ("F7_MULE", "LEGIT_TWO_WALLETS"):
                self.add_link(w, cif)
                w2 = self.add_wallet(p, before(), kyc_level, phone=self._phone(), email=None, lam=lam)
                self.add_link(w2, cif)
            elif cif and r.random() < 0.75:
                self.add_link(w, cif)

        self.persons_by_idx = persons_by_idx
        self.roles = roles

        # friend lists for realistic P2P counterparties
        wids = sorted(self.wallets)
        for wid in wids:
            self.wallets[wid]["friends"] = r.sample([x for x in wids if x != wid], r.randint(3, 6))

        # merchants
        for m in range(60):
            kind, mcc, risk = r.choice(MERCHANT_TYPES)
            self.merchants.append({"merchant_id": f"M{m + 1:04d}", "merchant_name": f"{r.choice(MERCHANT_WORDS)} {kind}",
                                   "mcc": mcc, "category": kind, "city": r.choices(CITIES, weights=CITY_WEIGHTS)[0][0],
                                   "risk_category": risk})

    # ------------------------------------------------------------------ customer changes (SCD2 cases)
    def build_customer_changes(self):
        r = self.r
        by_role = lambda role: [p for p in self.persons if p["role"] == role]

        # Demo: Sita Thapa changes her phone on 18 Nov 09:15 NPT (03:30 UTC). Also a SIM-swap victim.
        demo = by_role("F2_SIM_SWAP_DEMO")[0]
        self.demo_wallet = demo["wallets"][0]
        new_phone = self._phone()
        at = self._npt(self.start + timedelta(days=17), 9, 15)
        self.wallet_change(self.demo_wallet, at, phone=self._phone_fmt(new_phone))
        self.wallets[self.demo_wallet]["phone_changed_at"] = at
        self.wallets[self.demo_wallet]["phone"] = new_phone

        for p in by_role("F2_SIM_SWAP") + by_role("PHONE_CHANGE_LEGIT"):
            wid = p["wallets"][0]
            at = self._random_time(self.start + timedelta(days=r.randint(6, 26)))
            np_ = self._phone()
            self.wallet_change(wid, at, phone=self._phone_fmt(np_))
            self.wallets[wid]["phone_changed_at"] = at
            self.wallets[wid]["phone"] = np_

        # C-OOO: two updates for W000077; the newer one lands in an EARLIER file.
        w77 = self.persons_by_idx[76]["wallets"][0]
        self.ooo_wallet = w77
        a = self._npt(self.start + timedelta(days=9), 10, 0)
        b = self._npt(self.start + timedelta(days=10), 11, 0)
        new_city = "Pokhara" if self.wallets[w77]["row"]["city"] != "Pokhara" else "Butwal"
        row_a = self.wallet_change(w77, a, arrival=self.start + timedelta(days=11), city=new_city)
        row_b = self.wallet_change(w77, b, arrival=self.start + timedelta(days=10),
                                   email=f"updated.{self.r.randint(100, 999)}@gmail.com")
        self.truth_cases.append({"case": "C_OOO", "source_key": f"WALLET:{w77}", "other_true_person_id": "",
                                 "expected": f"2 new versions in event order; current email={row_b['email']} city={row_b['city']}"})

        # C-KYC: MIN -> FULL upgrades (DOB is collected at upgrade).
        for p in by_role("KYC_UPGRADE"):
            wid = p["wallets"][0]
            at = self._random_time(self.start + timedelta(days=r.randint(3, 27)))
            self.wallet_change(wid, at, kyc_level="FULL", dob=p["dob"].isoformat())
            self.wallets[wid]["kyc_upgrade_at"] = at

        # C-NOOP: same snapshot re-sent, only updated_at and the phone FORMAT differ -> must not open a version.
        for p in by_role("NOOP_RESEND"):
            wid = p["wallets"][0]
            w = self.wallets[wid]
            at = self._random_time(self.start + timedelta(days=r.randint(2, 28)))
            self.wallet_change(wid, at, phone=self._phone_fmt(w["phone"]))
            self.truth_cases.append({"case": "C_NOOP", "source_key": f"WALLET:{wid}", "other_true_person_id": "",
                                     "expected": "still exactly 1 SCD2 version"})

        # C-DEL: wallets closed on 25 Nov.
        for p in by_role("CLOSED"):
            wid = p["wallets"][0]
            at = self._npt(self.start + timedelta(days=24), 12, 0)
            self.wallet_change(wid, at, op="DELETE")
            self.wallets[wid]["closed_on"] = self.start + timedelta(days=24)

        # Bank address changes (city) for 10 normal customers.
        normal = [p for p in self.persons if p["role"] == "NORMAL" and p["cif"]]
        for p in r.sample(normal, 10):
            c = self.cifs[p["cif"]]
            row = dict(c["row"])
            row["address_city"] = r.choice([x for x, _ in CITIES if x != p["city"]])
            at = self._random_time(self.start + timedelta(days=r.randint(3, 27)))
            row["updated_at"] = self._iso_z(at)
            c["row"] = row
            self.bank_rows.append((self._npt_date(at), row))

    # ------------------------------------------------------------------ transactions
    def _txn(self, wid, etype, amount, ts, status="SUCCESS", counterparty=None, merchant=None, original=None,
             source=None, device=None, tag="NORMAL") -> dict:
        w = self.wallets[wid] if wid in self.wallets else None
        if source is None:
            source = self.r.choices(["wallet_app_v2", "partner_api", "legacy_ussd"], weights=[60, 30, 10])[0]
        t = {"txn_id": self._id("txn"), "wallet": wid, "type": etype, "amount": round(amount, 2), "ts": ts,
             "status": status, "counterparty": counterparty, "merchant": merchant, "original": original,
             "source": source, "device": device or (w["device"] if w else None),
             "city": (w["row"]["city"] if w else None), "tag": tag}
        self.txns.append(t)
        if w is not None and counterparty and etype == "P2P_TRANSFER" and status == "SUCCESS":
            w["paid"].add(counterparty)
        return t

    def _active(self, w, d: date) -> bool:
        reg = self._npt_date(w["registered_at"])
        return reg <= d and (w["closed_on"] is None or d < w["closed_on"]) and d not in w["skip_days"]

    def build_normal_activity(self):
        r = self.r
        wids = sorted(self.wallets)
        for d_i in range(self.days):
            d = self.start + timedelta(days=d_i)
            for wid in wids:
                w = self.wallets[wid]
                if not self._active(w, d):
                    continue
                for _ in range(self._poisson(w["lam"])):
                    ts = self._random_time(d)
                    if ts < w["registered_at"]:
                        ts = w["registered_at"] + timedelta(minutes=r.randint(5, 120))
                        if self._npt_date(ts) != d:
                            continue
                    full = w["kyc_level"] == "FULL"
                    etype = r.choices(["TOPUP", "P2P_TRANSFER", "MERCHANT_PAYMENT", "WITHDRAWAL"], weights=[20, 35, 38, 7])[0]
                    status = "FAILED" if r.random() < 0.04 else "SUCCESS"
                    if etype == "P2P_TRANSFER":
                        cp = r.choice(w["friends"]) if r.random() < 0.85 else r.choice(wids)
                        if cp == wid:
                            continue
                        self._txn(wid, etype, self._lognormal(1200, 0.8, 50, 20000 if full else 6000), ts, status, counterparty=cp)
                    elif etype == "MERCHANT_PAYMENT":
                        m = r.choice(self.merchants)["merchant_id"]
                        self._txn(wid, etype, self._lognormal(500, 0.9, 20, 6000), ts, status, merchant=m)
                    elif etype == "TOPUP":
                        self._txn(wid, etype, float(r.choice([500, 1000, 2000, 5000])), ts, status)
                    else:
                        self._txn(wid, etype, self._lognormal(2500, 0.6, 500, 10000 if full else 5000), ts, status)

        # Normal refunds of earlier merchant payments (~3%).
        payments = [t for t in self.txns if t["type"] == "MERCHANT_PAYMENT" and t["status"] == "SUCCESS"]
        for t in r.sample(payments, int(len(payments) * 0.03)):
            ts = t["ts"] + timedelta(days=r.randint(1, 5), minutes=r.randint(0, 600))
            if self._npt_date(ts) > self.end:
                continue
            amt = t["amount"] if r.random() < 0.7 else round(t["amount"] * r.uniform(0.2, 0.9), 2)
            self._txn(t["wallet"], "REFUND", amt, ts, merchant=t["merchant"], original=t["txn_id"], source="partner_api")

    def _flag(self, rule, p, wid="", planted="FRAUD", note=""):
        self.truth_flags.append({"rule_id": rule, "true_person_id": p["true_person_id"], "wallet_account_id": wid,
                                 "planted_as": planted, "note": note})

    def build_fraud(self):
        r = self.r
        by_role = lambda role: [p for p in self.persons if p["role"] == role]
        wids = sorted(self.wallets)
        normal_wallets = [w for w in wids if self.wallets[w]["person"]["role"] == "NORMAL"]

        def stranger(wid):
            w = self.wallets[wid]
            while True:
                c = r.choice(normal_wallets)
                if c != wid and c not in w["friends"] and c not in w["paid"]:
                    return c

        # R01 velocity burst: 12-15 P2P in under an hour (near misses: 8 in an hour).
        for role, n_range, planted in (("F1_VELOCITY", (12, 15), "FRAUD"), ("NEAR_VELOCITY", (8, 8), "NEAR_MISS")):
            for p in by_role(role):
                wid = p["wallets"][0]
                d = self.start + timedelta(days=r.randint(4, 27))
                t0 = self._npt(d, 19, r.randint(0, 9))
                n = r.randint(*n_range)
                for k in range(n):
                    self._txn(wid, "P2P_TRANSFER", r.uniform(300, 1500), t0 + timedelta(minutes=k * (3 if planted == "FRAUD" else 7), seconds=r.randint(0, 50)),
                              counterparty=stranger(wid), source="wallet_app_v2", tag=role)
                self._flag("R01_VELOCITY_BURST", p, wid, planted, f"{n} P2P from {self._iso_z(t0)}")

        # R02 SIM swap: phone change, then a big transfer to a new counterparty from a new device within 24h.
        for p in by_role("F2_SIM_SWAP_DEMO") + by_role("F2_SIM_SWAP"):
            wid = p["wallets"][0]
            w = self.wallets[wid]
            at = w["phone_changed_at"]
            new_dev = f"DEV-{r.getrandbits(32):08x}"
            ts = at + timedelta(hours=r.randint(4, 8), minutes=r.randint(0, 59))
            self._txn(wid, "P2P_TRANSFER", r.uniform(50_000, 80_000), ts, counterparty=stranger(wid),
                      source="wallet_app_v2", device=new_dev, tag="F2")
            self._flag("R02_SIM_SWAP", p, wid, "FRAUD", f"phone changed {self._iso_z(at)}")
        for p in by_role("PHONE_CHANGE_LEGIT"):
            self._flag("R02_SIM_SWAP", p, p["wallets"][0], "NEAR_MISS", "phone change, no large transfer")

        # R03 structuring: transfers just under NPR 100,000 within a day.
        for role, n, planted in (("F3_STRUCTURING", None, "FRAUD"), ("NEAR_STRUCTURING", 3, "NEAR_MISS")):
            for p in by_role(role):
                wid = p["wallets"][0]
                d = self.start + timedelta(days=r.randint(3, 27))
                k = n or r.randint(4, 5)
                for j in range(k):
                    self._txn(wid, "P2P_TRANSFER", r.uniform(90_000, 99_999.99), self._npt(d, 9 + j * 3, r.randint(0, 59)),
                              counterparty=r.choice(self.wallets[wid]["friends"]), source="partner_api", tag=role)
                self._flag("R03_STRUCTURING", p, wid, planted, f"{k} transfers in band on {d}")

        # R04 refund abuse: >=3 orphan refunds within 7 days (sum >= 10k).
        for p in by_role("F4_REFUND_ABUSE"):
            wid = p["wallets"][0]
            d0 = self.start + timedelta(days=r.randint(2, 20))
            for j in range(4):
                ts = self._random_time(d0 + timedelta(days=j + r.randint(0, 1)))
                t = self._txn(wid, "REFUND", r.uniform(3_000, 6_000), ts, merchant=r.choice(self.merchants)["merchant_id"],
                              original=f"TXN9{r.randint(10**8, 10**9 - 1)}", source="partner_api", tag="F4")
                self.truth_defects.append({"defect": "D8_ORPHAN_REFUND", "txn_id": t["txn_id"], "event_id": "",
                                           "expected": "refund_link ORPHAN (F4 person)"})
            self._flag("R04_REFUND_ABUSE", p, wid, "FRAUD", "4 orphan refunds")
        # 10 single orphan refunds on ordinary wallets: suspicious alone, but below the rule threshold.
        for wid in r.sample(normal_wallets, 10):
            t = self._txn(wid, "REFUND", r.uniform(500, 2_500), self._random_time(self.start + timedelta(days=r.randint(1, 26))),
                          merchant=r.choice(self.merchants)["merchant_id"], original=f"TXN9{r.randint(10**8, 10**9 - 1)}",
                          source="partner_api", tag="D8")
            self.truth_defects.append({"defect": "D8_ORPHAN_REFUND", "txn_id": t["txn_id"], "event_id": "",
                                       "expected": "refund_link ORPHAN (single, near miss for R04)"})

        # R06 limit splitting: each MIN wallet under 25k/day, the person together above it.
        for p in by_role("F6_LIMIT_SPLITTING"):
            d = self.start + timedelta(days=r.randint(21, 27))   # both wallets exist by then
            for wid in p["wallets"]:
                self.wallets[wid]["skip_days"].add(d)
                total = r.uniform(18_000, 24_000)
                parts = [total * x for x in (0.4, 0.35, 0.25)]
                for j, amt in enumerate(parts):
                    self._txn(wid, "P2P_TRANSFER", amt, self._npt(d, 10 + j * 3, r.randint(0, 59)),
                              counterparty=stranger(wid), source="wallet_app_v2", tag="F6")
            self._flag("R06_LIMIT_SPLITTING", p, "", "FRAUD", f"{len(p['wallets'])} wallets on {d}")

        # R07 mule fan-in: many different people pay into one person's wallets, then it is withdrawn.
        for p in by_role("F7_MULE"):
            d = self.start + timedelta(days=r.randint(5, 27))
            senders = r.sample(normal_wallets, r.randint(10, 14))
            total = 0.0
            for k, s in enumerate(senders):
                target = p["wallets"][k % len(p["wallets"])]
                amt = r.uniform(3_000, 9_000)
                total += amt
                self._txn(s, "P2P_TRANSFER", amt, self._npt(d, 9 + k // 3, r.randint(0, 59)), counterparty=target,
                          source="wallet_app_v2", tag="F7_IN")
            for wid in p["wallets"]:
                self._txn(wid, "WITHDRAWAL", total * 0.45, self._npt(d, 18, r.randint(0, 59)), source="partner_api", tag="F7_OUT")
            self._flag("R07_MULE_FAN_IN", p, "", "FRAUD", f"{len(senders)} senders on {d}")

        # R06 near miss: legit people with two FULL wallets.
        for p in by_role("LEGIT_TWO_WALLETS"):
            self._flag("R05_MULTI_ACCOUNT", p, "", "NEAR_MISS", "2 wallets (threshold is 3)")

    # ------------------------------------------------------------------ events and defects
    def _fmt_amount(self, amount: float, source: str):
        if source == "wallet_app_v2":
            return int(round(amount * 100)), "PAISA"
        if source == "partner_api":
            return f"{amount:,.2f}", "NPR"
        return round(amount, 2), None  # legacy_ussd: rupees, unit omitted

    def _fmt_ts(self, ts: datetime, source: str) -> str:
        if source == "wallet_app_v2":
            return ts.astimezone(NPT).isoformat(timespec="seconds")          # 2026-11-12T21:30:05+05:45
        if source == "partner_api":
            return self._iso_z(ts)                                           # 2026-11-12T15:45:05Z
        return ts.astimezone(NPT).strftime("%Y-%m-%d %H:%M:%S")              # naive NPT (contract: USSD is NPT)

    def _event(self, t: dict, status: str, ts: datetime, event_id=None) -> dict:
        amount, unit = self._fmt_amount(t["amount"], t["source"])
        ev = {
            "event_id": event_id or self._event_id(), "txn_id": t["txn_id"], "event_type": t["type"], "status": status,
            "wallet_account_id": t["wallet"], "counterparty_account_id": t["counterparty"], "merchant_id": t["merchant"],
            "amount": amount, "source_system": t["source"], "original_txn_id": t["original"],
            "channel": {"wallet_app_v2": "APP", "partner_api": "PARTNER", "legacy_ussd": "USSD"}.get(t["source"], "UNKNOWN"),
            "device_id": t["device"], "geo_city": t["city"], "event_ts": self._fmt_ts(ts, t["source"]),
            "idempotency_key": "IDK-" + t["txn_id"][3:],
        }
        if unit is not None:
            ev["amount_unit"] = unit
        return ev

    def build_events(self):
        r = self.r
        defect_pool = [t for t in self.txns if t["tag"] == "NORMAL"]
        r.shuffle(defect_pool)
        cut = iter(range(len(defect_pool)))
        take = lambda k: [defect_pool[next(cut)] for _ in range(k)]

        n = len(defect_pool)
        late = {t["txn_id"]: r.randint(1, 3) for t in take(int(n * 0.05))}                   # D4
        very_late = {t["txn_id"] for t in take(20) if self._npt_date(t["ts"]) <= self.start + timedelta(days=21)}  # D5
        ooo = {t["txn_id"] for t in take(int(n * 0.02))}                                       # D3
        retry = {t["txn_id"] for t in take(int(n * 0.01))}                                     # D2

        # D9: refund arrives before its parent payment (parent delayed).
        refunds = [t for t in self.txns if t["type"] == "REFUND" and t["tag"] == "NORMAL" and t["original"]]
        by_id = {t["txn_id"]: t for t in self.txns}
        parent_delay = {}
        for t in r.sample(refunds, min(25, len(refunds))):
            parent = by_id[t["original"]]
            if parent["txn_id"] in late or parent["txn_id"] in very_late or parent["txn_id"] in ooo:
                continue
            gap = (self._npt_date(t["ts"]) - self._npt_date(parent["ts"])).days
            parent_delay[parent["txn_id"]] = gap + r.randint(1, 2)
            self.truth_defects.append({"defect": "D9_REFUND_BEFORE_PARENT", "txn_id": t["txn_id"], "event_id": "",
                                       "expected": f"PENDING_PARENT until parent {parent['txn_id']} lands, then MATCHED"})
        # D10: over-refunds (refund larger than the parent) on 10 normal refunds.
        for t in r.sample([x for x in refunds if x["original"] not in parent_delay], 10):
            t["amount"] = round(by_id[t["original"]]["amount"] * 1.5, 2)
            self.truth_defects.append({"defect": "D10_OVER_REFUND", "txn_id": t["txn_id"], "event_id": "",
                                       "expected": "refund_link MATCHED_OVER_REFUND"})

        for tid in late:
            self.truth_defects.append({"defect": "D4_LATE_1_3_DAYS", "txn_id": tid, "event_id": "", "expected": "counted on its event day after rerun"})
        for tid in very_late:
            self.truth_defects.append({"defect": "D5_VERY_LATE", "txn_id": tid, "event_id": "", "expected": "arrives 2026-12-01, is_late=true"})
        for tid in ooo:
            self.truth_defects.append({"defect": "D3_OUT_OF_ORDER", "txn_id": tid, "event_id": "", "expected": "final status wins although INITIATED arrives a day later"})
        for tid in retry:
            self.truth_defects.append({"defect": "D2_RETRY_DUPLICATE", "txn_id": tid, "event_id": "", "expected": "one row in silver"})

        all_events = []
        for t in self.txns:
            day = self._npt_date(t["ts"])
            arrival = day
            if t["txn_id"] in late:
                arrival = day + timedelta(days=late[t["txn_id"]])
            if t["txn_id"] in very_late:
                arrival = self.catchup
            if t["txn_id"] in parent_delay:
                arrival = day + timedelta(days=parent_delay[t["txn_id"]])
            arrival = min(arrival, self.catchup)
            e1 = self._event(t, "INITIATED", t["ts"])
            e2 = self._event(t, t["status"], t["ts"] + timedelta(seconds=r.randint(1, 20)))
            a1 = arrival + timedelta(days=1) if t["txn_id"] in ooo else arrival
            all_events.append((min(a1, self.catchup), e1, t))
            all_events.append((arrival, e2, t))
            if t["txn_id"] in retry:
                e3 = self._event(t, t["status"], t["ts"] + timedelta(seconds=r.randint(22, 50)))
                all_events.append((arrival, e3, t))

        # D1: exact duplicates of 3% of normal events, re-sent in the next day's file.
        normal_events = [x for x in all_events if x[2]["tag"] == "NORMAL"]
        for arrival, ev, t in r.sample(normal_events, int(len(normal_events) * 0.03)):
            all_events.append((min(arrival + timedelta(days=1), self.catchup), dict(ev), t))
            self.truth_defects.append({"defect": "D1_EXACT_DUPLICATE", "txn_id": ev["txn_id"], "event_id": ev["event_id"],
                                       "expected": "bronze keeps 2 copies, silver 1 row"})

        self.events = [(a, ev) for a, ev, _ in all_events]
        self._quarantine_cases()

    def _bad_event(self, d: date, **overrides) -> dict:
        r = self.r
        wid = r.choice(sorted(self.wallets))
        t = {"txn_id": f"TXN8{r.randint(10**8, 10**9 - 1)}", "wallet": wid, "type": "MERCHANT_PAYMENT",
             "amount": r.uniform(100, 3000), "ts": self._random_time(d), "status": "SUCCESS", "counterparty": None,
             "merchant": r.choice(self.merchants)["merchant_id"], "original": None, "source": "wallet_app_v2",
             "device": self.wallets[wid]["device"], "city": self.wallets[wid]["row"]["city"], "tag": "BAD"}
        ev = self._event(t, "SUCCESS", t["ts"])
        ev.update(overrides)
        return ev

    def _quarantine_cases(self):
        r = self.r
        day = lambda: self.start + timedelta(days=r.randint(0, self.days - 1))

        def add(code, reason, ev, d):
            self.events.append((d, ev))
            self.truth_defects.append({"defect": code, "txn_id": ev.get("txn_id", ""), "event_id": ev.get("event_id", ""),
                                       "expected": f"quarantine: {reason}"})

        for _ in range(20):   # D7a: PAISA declared but a decimal value
            d = day()
            add("D7_UNIT_CONFLICT", "UNIT_CONFLICT", self._bad_event(d, amount=f"{r.uniform(100, 3000):.2f}", amount_unit="PAISA"), d)
        for _ in range(20):   # D7b: unknown source system, no unit
            d = day()
            ev = self._bad_event(d, source_system="partner_api_v0", channel="PARTNER")
            ev.pop("amount_unit", None)
            add("D7_UNKNOWN_UNIT", "UNKNOWN_UNIT", ev, d)
        for _ in range(12):
            d = day()
            add("D11_NULL_WALLET", "NULL_WALLET", self._bad_event(d, wallet_account_id=None), d)
        for _ in range(12):
            d = day()
            add("D11_NON_POSITIVE_AMOUNT", "NON_POSITIVE_AMOUNT", self._bad_event(d, amount=r.choice([0, -50000, -125000])), d)
        for _ in range(10):
            d = day()
            add("D11_FUTURE_TIMESTAMP", "BAD_TIMESTAMP", self._bad_event(d, event_ts="2027-0%d-15T10:00:00+05:45" % r.randint(1, 9)), d)
        for _ in range(12):
            d = day()
            add("D11_UNKNOWN_EVENT_TYPE", "UNKNOWN_EVENT_TYPE", self._bad_event(d, event_type="CASHBACK"), d)
        for _ in range(8):
            d = day()
            add("D11_REFUND_WITHOUT_REF", "REFUND_WITHOUT_REF", self._bad_event(d, event_type="REFUND", original_txn_id=None), d)
        for _ in range(15):   # D12: truncated JSON lines
            d = day()
            raw = json.dumps(self._bad_event(d))
            cut = r.randint(20, len(raw) - 10)
            self.events.append((d, raw[:cut]))
            self.truth_defects.append({"defect": "D12_MALFORMED_JSON", "txn_id": "", "event_id": "", "expected": "quarantine: PARSE_ERROR"})

    # ------------------------------------------------------------------ writing
    def _day_dir(self, out: str, d: date) -> str:
        return os.path.join(out, "releases", f"day_{(d - self.start).days + 1:02d}")

    def _write_csv(self, path: str, rows: list[dict], fields: list[str]):
        os.makedirs(os.path.dirname(path), exist_ok=True)
        with open(path, "w", newline="", encoding="utf-8") as f:
            w = csv.DictWriter(f, fieldnames=fields, extrasaction="ignore")
            w.writeheader()
            for row in rows:
                w.writerow({k: ("" if row.get(k) is None else row.get(k)) for k in fields})

    def write(self, out: str) -> dict:
        r = self.r
        drift_from = self.start + timedelta(days=9)  # D14: new field merchant_category from day 10
        mcat = {m["merchant_id"]: m["category"] for m in self.merchants}

        by_day: dict[date, list] = {}
        for a, ev in self.events:
            by_day.setdefault(a, []).append(ev)
        n_lines = 0
        for d, evs in sorted(by_day.items()):
            r.shuffle(evs)
            path = os.path.join(self._day_dir(out, d), "events", f"arrival_date={d.isoformat()}", f"events_{d:%Y%m%d}.json")
            os.makedirs(os.path.dirname(path), exist_ok=True)
            with open(path, "w", encoding="utf-8") as f:
                for ev in evs:
                    if isinstance(ev, str):
                        f.write(ev + "\n")
                    else:
                        if d >= drift_from:
                            ev = dict(ev)
                            ev["merchant_category"] = mcat.get(ev.get("merchant_id"))
                        f.write(json.dumps(ev) + "\n")
                    n_lines += 1

        def write_rows(rows, sub, prefix, fields=None, jsonl=False):
            grouped: dict[date, list] = {}
            for a, row in rows:
                grouped.setdefault(a, []).append(row)
            for d, rs in grouped.items():
                if jsonl:
                    path = os.path.join(self._day_dir(out, d), sub, f"{prefix}_{d:%Y%m%d}.json")
                    os.makedirs(os.path.dirname(path), exist_ok=True)
                    with open(path, "w", encoding="utf-8") as f:
                        for row in rs:
                            f.write(json.dumps(row) + "\n")
                else:
                    self._write_csv(os.path.join(self._day_dir(out, d), sub, f"{prefix}_{d:%Y%m%d}.csv"), rs, fields)

        write_rows(self.wallet_rows, "wallet_customers", "wallet_customers",
                   ["wallet_account_id", "full_name", "phone", "email", "dob", "kyc_level", "city", "op", "updated_at"])
        write_rows(self.bank_rows, "bank_customers", "bank_customers",
                   ["cif_id", "first_name", "middle_name", "last_name", "mobile_no", "email", "dob", "citizenship_no",
                    "address_city", "branch_code", "op", "updated_at"])
        write_rows(self.kyc_rows, "kyc_records", "kyc_records", jsonl=True)
        write_rows(self.link_rows, "bank_links", "bank_links",
                   ["link_id", "wallet_account_id", "cif_id", "bank_account_no", "link_status", "updated_at"])
        self._write_csv(os.path.join(self._day_dir(out, self.start), "merchants", f"merchants_{self.start:%Y%m%d}.csv"),
                        self.merchants, ["merchant_id", "merchant_name", "mcc", "category", "city", "risk_category"])

        truth = os.path.join(out, "_truth")
        self._write_csv(os.path.join(truth, "person_truth.csv"), self.truth_records, ["source_key", "true_person_id", "role"])
        self._write_csv(os.path.join(truth, "expected_flags.csv"), self.truth_flags,
                        ["rule_id", "true_person_id", "wallet_account_id", "planted_as", "note"])
        self._write_csv(os.path.join(truth, "defects.csv"), self.truth_defects, ["defect", "txn_id", "event_id", "expected"])
        self._write_csv(os.path.join(truth, "identity_cases.csv"), self.truth_cases,
                        ["case", "source_key", "other_true_person_id", "expected"])
        self._write_csv(os.path.join(truth, "persons.csv"),
                        [{**{k: v for k, v in p.items() if k not in ("wallets",)}, "wallets": "|".join(p["wallets"])}
                         for p in self.persons],
                        ["true_person_id", "role", "first", "middle", "last", "gender", "city", "dob", "phone", "email",
                         "citizenship", "cif", "kyc", "wallets"])

        summary = {
            "seed_persons": len(self.persons), "wallets": len(self.wallets), "bank_cifs": len(self.cifs),
            "kyc_records": len(self.kyc_rows), "bank_links": len(self.link_rows),
            "transactions": len(self.txns), "event_lines": n_lines,
            "event_period": f"{self.start} to {self.end}", "late_catchup_arrival": str(self.catchup),
            "demo_wallet_phone_change": self.demo_wallet,
            "demo_wallet_out_of_order_updates": self.ooo_wallet,
            "wrong_match_father_wallet": next(c["source_key"] for c in self.truth_cases if c["case"] == "WRONG_MATCH_DEMO"),
            "planted_flags": {k: sum(1 for f in self.truth_flags if f["rule_id"] == k and f["planted_as"] == "FRAUD")
                              for k in sorted({f["rule_id"] for f in self.truth_flags})},
            "planted_defects": {k: sum(1 for x in self.truth_defects if x["defect"] == k)
                                for k in sorted({x["defect"] for x in self.truth_defects})},
        }
        os.makedirs(truth, exist_ok=True)
        with open(os.path.join(truth, "summary.json"), "w") as f:
            json.dump(summary, f, indent=2)
        return summary


def generate(out: str, seed: int = 42, n_persons: int = 400, start_date: str = "2026-11-01", days: int = 30) -> dict:
    g = WalletDataGenerator(seed, n_persons, start_date, days)
    g.build_population()
    g.build_customer_changes()
    g.build_normal_activity()
    g.build_fraud()
    g.build_events()
    return g.write(out)


if __name__ == "__main__":
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--out", default="data")
    ap.add_argument("--seed", type=int, default=DEFAULTS["seed"])
    ap.add_argument("--persons", type=int, default=DEFAULTS["n_persons"])
    args = ap.parse_args()
    print(json.dumps(generate(args.out, args.seed, args.persons), indent=2))

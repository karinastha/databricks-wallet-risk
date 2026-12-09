from datetime import datetime

from pyspark.sql import Row
from pyspark.sql import functions as F

from wallet360 import silver


def test_phone_formats_normalise_to_ten_digits(spark):
    raw = ["9841234567", "+977-9841234567", "984-1234567", "+977 984 123 4567", "9779841234567", "12345", None]
    df = spark.createDataFrame([(x,) for x in raw], "p string")
    got = [r.n for r in df.select(silver.norm_phone("p").alias("n")).collect()]
    assert got == ["9841234567"] * 5 + [None, None]


def test_name_tokens_ignore_order_case_punctuation_and_middle_names(spark):
    raw = ["THAPA, SITA KUMARI", "Sita Thapa", "sita kumari thapa", "K.C., Ram Bahadur"]
    df = spark.createDataFrame([(x,) for x in raw], "n string")
    got = [r.t for r in df.select(silver.name_tokens("n").alias("t")).collect()]
    assert got[0] == got[1] == got[2] == ["sita", "thapa"]
    assert got[3] == ["kc", "ram"]


def test_display_name_reorders_last_first(spark):
    df = spark.createDataFrame([("THAPA, SITA KUMARI",)], "n string")
    assert df.select(silver.display_name("n").alias("d")).first().d == "Sita Kumari Thapa"


def _bronze_row(**kw):
    base = dict(event_id="EV1", txn_id="TXN1", event_type="P2P_TRANSFER", status="SUCCESS", wallet_account_id="W1",
                counterparty_account_id="W2", merchant_id=None, original_txn_id=None, source_system="wallet_app_v2",
                channel="APP", device_id="D", geo_city="Kathmandu", idempotency_key="K", event_ts="2026-11-12T21:30:05+05:45",
                amount="125050", amount_unit="PAISA", source_file="/x/arrival_date=2026-11-12/e.json",
                ingested_at=datetime(2026, 11, 13), _rescued_data=None)
    base.update(kw)
    return Row(**base)


def _typed(spark, rows):
    schema = ("event_id string, txn_id string, event_type string, status string, wallet_account_id string, "
              "counterparty_account_id string, merchant_id string, original_txn_id string, source_system string, "
              "channel string, device_id string, geo_city string, idempotency_key string, event_ts string, amount string, "
              "amount_unit string, source_file string, ingested_at timestamp, _rescued_data string")
    return silver.type_wallet_events(spark.createDataFrame(rows, schema)).collect()


def test_units_are_normalised_to_paisa(spark):
    rows = _typed(spark, [
        _bronze_row(txn_id="A", amount="125050", amount_unit="PAISA"),
        _bronze_row(txn_id="B", amount="1,250.50", amount_unit="NPR", source_system="partner_api"),
        _bronze_row(txn_id="C", amount="1250.5", amount_unit=None, source_system="legacy_ussd"),
    ])
    assert [r.amount_paisa for r in rows] == [125050, 125050, 125050]
    assert [r.unit_inferred for r in rows] == [False, False, True]
    assert all(r.dq_failures == [] for r in rows)


def test_unit_conflict_and_unknown_source_are_quarantined(spark):
    rows = _typed(spark, [
        _bronze_row(txn_id="A", amount="1250.50", amount_unit="PAISA"),
        _bronze_row(txn_id="B", amount="1250", amount_unit=None, source_system="partner_api_v0"),
    ])
    assert rows[0].primary_reason == "UNIT_CONFLICT"
    assert rows[1].primary_reason == "UNKNOWN_UNIT"


def test_three_timestamp_styles_mean_the_same_instant(spark):
    rows = _typed(spark, [
        _bronze_row(txn_id="A", event_ts="2026-11-12T21:30:05+05:45"),
        _bronze_row(txn_id="B", event_ts="2026-11-12T15:45:05Z", source_system="partner_api", amount="1250.50", amount_unit="NPR"),
        _bronze_row(txn_id="C", event_ts="2026-11-12 21:30:05", source_system="legacy_ussd", amount="1250.5", amount_unit=None),
    ])
    assert len({r.event_ts for r in rows}) == 1


def test_null_predicate_fails_instead_of_passing(spark):
    rows = _typed(spark, [_bronze_row(event_type=None)])
    assert "UNKNOWN_EVENT_TYPE" in rows[0].dq_failures


def test_arrival_date_comes_from_the_folder(spark):
    rows = _typed(spark, [_bronze_row()])
    assert str(rows[0].arrival_date) == "2026-11-12"


def test_event_after_its_own_ingestion_is_a_bad_timestamp(spark):
    rows = _typed(spark, [_bronze_row(event_ts="2027-03-15T10:00:00+05:45")])
    assert rows[0].primary_reason == "BAD_TIMESTAMP"

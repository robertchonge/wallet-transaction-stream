from datetime import datetime, timezone
from decimal import Decimal

from walletstream.validation import parse_event_time, validate

NOW = datetime(2026, 12, 1, 12, 0, tzinfo=timezone.utc)


def good(**overrides):
    record = {
        "txn_id": "t-1",
        "account_id": "ACC00001",
        "amount": 25.5,
        "currency": "USD",
        "merchant_category": "fuel",
        "channel": "mobile",
        "event_time": "2026-12-01T11:59:30Z",
    }
    record.update(overrides)
    return record


def test_valid_record_is_accepted():
    txn, errors = validate(good(), now=NOW)
    assert errors == []
    assert txn.amount == Decimal("25.5")
    assert txn.event_time.tzinfo is not None


def test_payload_must_be_an_object():
    txn, errors = validate(["not", "a", "dict"], now=NOW)
    assert txn is None and errors == ["payload is not a JSON object"]


def test_missing_fields_are_listed():
    record = good()
    del record["account_id"]
    txn, errors = validate(record, now=NOW)
    assert txn is None
    assert "missing field: account_id" in errors


def test_non_positive_amount_is_rejected():
    for amount in (0, -3):
        txn, errors = validate(good(amount=amount), now=NOW)
        assert txn is None
        assert "amount must be greater than zero" in errors


def test_amount_over_limit_is_rejected():
    txn, errors = validate(good(amount=1_000_000), now=NOW)
    assert txn is None and any("exceeds" in e for e in errors)


def test_non_numeric_amount_is_rejected():
    for amount in ("abc", True, "NaN"):
        txn, errors = validate(good(amount=amount), now=NOW)
        assert txn is None and errors


def test_unknown_currency_and_channel_are_both_reported():
    txn, errors = validate(good(currency="XXX", channel="fax"), now=NOW)
    assert txn is None
    assert len(errors) == 2


def test_invalid_timestamp_is_rejected():
    txn, errors = validate(good(event_time="yesterday-ish"), now=NOW)
    assert txn is None
    assert "event_time is not a valid ISO 8601 timestamp" in errors


def test_future_timestamp_is_rejected():
    txn, errors = validate(good(event_time="2026-12-01T13:00:00Z"), now=NOW)
    assert txn is None and "event_time is in the future" in errors


def test_naive_timestamp_is_read_as_utc():
    parsed = parse_event_time("2026-12-01T10:00:00")
    assert parsed == datetime(2026, 12, 1, 10, 0, tzinfo=timezone.utc)

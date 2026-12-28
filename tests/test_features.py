from datetime import datetime, timedelta, timezone
from decimal import Decimal

from walletstream.features import compute_account_features
from walletstream.models import Transaction

AS_OF = datetime(2026, 12, 1, 12, 0, tzinfo=timezone.utc)


def txn(txn_id, account, amount, minutes_ago, category="fuel"):
    return Transaction(
        txn_id=txn_id,
        account_id=account,
        amount=Decimal(str(amount)),
        currency="USD",
        merchant_category=category,
        channel="mobile",
        event_time=AS_OF - timedelta(minutes=minutes_ago),
    )


def test_features_are_grouped_per_account():
    txns = [txn("1", "A", 10, 5), txn("2", "A", 30, 10, "airtime"), txn("3", "B", 5, 1)]
    features = compute_account_features(txns, AS_OF)
    assert features["A"]["txn_count"] == 2
    assert features["A"]["total_amount"] == 40.0
    assert features["A"]["avg_amount"] == 20.0
    assert features["A"]["max_amount"] == 30.0
    assert features["A"]["distinct_categories"] == 2
    assert features["B"]["txn_count"] == 1
    assert features["B"]["amount_std"] == 0.0


def test_events_after_as_of_are_excluded_to_avoid_leakage():
    future = txn("9", "A", 999, -30)  # 30 minutes after AS_OF
    features = compute_account_features([txn("1", "A", 10, 5), future], AS_OF)
    assert features["A"]["txn_count"] == 1
    assert features["A"]["max_amount"] == 10.0


def test_events_outside_the_window_are_excluded():
    old = txn("8", "A", 50, 60 * 30)  # 30 hours earlier
    assert compute_account_features([old], AS_OF) == {}


def test_night_share_uses_utc_hours():
    night = Transaction("n", "A", Decimal("1"), "USD", "fuel", "mobile",
                        datetime(2026, 12, 1, 2, 0, tzinfo=timezone.utc))
    day = txn("d", "A", 1, 10)
    features = compute_account_features([night, day], AS_OF)
    assert features["A"]["night_txn_share"] == 0.5

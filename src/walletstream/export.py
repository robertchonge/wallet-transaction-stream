import csv
from datetime import datetime, timedelta, timezone

from .config import Settings
from .features import compute_account_features
from .models import Transaction
from .sink import connect
from .validation import parse_event_time

QUERY = """
SELECT txn_id, account_id, amount, currency, merchant_category, channel, event_time
FROM transactions
WHERE event_time > %s AND event_time <= %s
"""

COLUMNS = ["account_id", "as_of", "txn_count", "total_amount", "avg_amount",
           "max_amount", "amount_std", "distinct_categories", "night_txn_share"]


def export_features(as_of=None, window_hours=24, out="features.csv"):
    """Write per-account features to CSV using only events up to `as_of`."""
    as_of_dt = parse_event_time(as_of) if as_of else datetime.now(timezone.utc)
    window = timedelta(hours=window_hours)

    conn = connect(Settings().db_dsn)
    with conn.cursor() as cur:
        cur.execute(QUERY, (as_of_dt - window, as_of_dt))
        txns = [Transaction(*row) for row in cur.fetchall()]
    conn.close()

    features = compute_account_features(txns, as_of_dt, window)
    with open(out, "w", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=COLUMNS)
        writer.writeheader()
        for account_id, values in sorted(features.items()):
            writer.writerow({"account_id": account_id, "as_of": as_of_dt.isoformat(), **values})
    print(f"wrote {len(features)} accounts to {out}")

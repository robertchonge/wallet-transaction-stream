"""Per-account features for ML, computed point-in-time.

Only events with `event_time <= as_of` are used. Applying the same rule when building
training data and when scoring live prevents the model from seeing the future.
"""
from __future__ import annotations

from datetime import datetime, timedelta
from statistics import mean, pstdev
from typing import Iterable

from .models import Transaction


def compute_account_features(
    transactions: Iterable[Transaction],
    as_of: datetime,
    window: timedelta = timedelta(hours=24),
) -> dict[str, dict]:
    start = as_of - window
    grouped: dict[str, list[Transaction]] = {}
    for txn in transactions:
        if start < txn.event_time <= as_of:
            grouped.setdefault(txn.account_id, []).append(txn)

    features = {}
    for account_id, txns in grouped.items():
        amounts = [float(t.amount) for t in txns]
        night = sum(1 for t in txns if t.event_time.hour < 5)  # 00:00 to 04:59 UTC
        features[account_id] = {
            "txn_count": len(txns),
            "total_amount": round(sum(amounts), 2),
            "avg_amount": round(mean(amounts), 2),
            "max_amount": round(max(amounts), 2),
            "amount_std": round(pstdev(amounts), 2) if len(amounts) > 1 else 0.0,
            "distinct_categories": len({t.merchant_category for t in txns}),
            "night_txn_share": round(night / len(txns), 3),
        }
    return features

from dataclasses import dataclass
from datetime import datetime
from decimal import Decimal


@dataclass(frozen=True)
class Transaction:
    """A validated wallet transaction. `event_time` is always timezone-aware UTC."""

    txn_id: str
    account_id: str
    amount: Decimal
    currency: str
    merchant_category: str
    channel: str
    event_time: datetime

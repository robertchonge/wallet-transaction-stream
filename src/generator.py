"""Synthetic wallet events, including deliberately broken ones for demos and tests."""
import json
import uuid
from datetime import timedelta

CATEGORIES = ["groceries", "fuel", "airtime", "utilities", "transport", "restaurants", "education"]
CHANNELS = ["mobile", "pos", "web", "agent"]
CURRENCIES = ["USD", "ZWG", "ZAR"]
CURRENCY_WEIGHTS = [0.6, 0.35, 0.05]
AMOUNT_CAP = 49_999.0


def new_transaction(rng, now, accounts):
    """Return a valid transaction dict. `rng` is a `random.Random` for reproducible runs."""
    amount = max(0.5, round(rng.lognormvariate(3.0, 1.0), 2))
    if rng.random() < 0.01:  # occasional unusually large payment
        amount = round(amount * 40, 2)
    delay = timedelta(seconds=rng.uniform(0, 3))
    if rng.random() < 0.02:  # occasional late-arriving event
        delay = timedelta(minutes=rng.uniform(5, 15))
    return {
        "txn_id": str(uuid.UUID(int=rng.getrandbits(128))),
        "account_id": rng.choice(accounts),
        "amount": min(amount, AMOUNT_CAP),
        "currency": rng.choices(CURRENCIES, CURRENCY_WEIGHTS)[0],
        "merchant_category": rng.choice(CATEGORIES),
        "channel": rng.choice(CHANNELS),
        "event_time": (now - delay).isoformat(),
    }


def corrupt(rng, record):
    """Return the bytes of a deliberately broken version of `record`."""
    kind = rng.choice(["missing_field", "negative_amount", "bad_currency", "bad_timestamp", "not_json"])
    if kind == "not_json":
        return b"{this is not valid json"
    broken = dict(record)
    if kind == "missing_field":
        broken.pop(rng.choice(["account_id", "amount", "event_time"]))
    elif kind == "negative_amount":
        broken["amount"] = -abs(broken["amount"])
    elif kind == "bad_currency":
        broken["currency"] = "XXX"
    else:
        broken["event_time"] = "yesterday-ish"
    return json.dumps(broken).encode("utf-8")

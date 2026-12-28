import json
import random
from datetime import datetime, timezone

from walletstream.cli import build_parser
from walletstream.generator import corrupt, new_transaction
from walletstream.validation import validate

NOW = datetime(2026, 12, 1, 12, 0, tzinfo=timezone.utc)
ACCOUNTS = [f"ACC{i:05d}" for i in range(1, 21)]


def test_generated_transactions_pass_validation():
    rng = random.Random(7)
    for _ in range(300):
        txn, errors = validate(new_transaction(rng, NOW, ACCOUNTS), now=NOW)
        assert errors == [] and txn is not None


def test_corrupted_events_never_pass_validation():
    rng = random.Random(11)
    for _ in range(300):
        record = new_transaction(rng, NOW, ACCOUNTS)
        payload = corrupt(rng, record)
        try:
            decoded = json.loads(payload)
        except ValueError:
            continue  # not JSON at all: rejected before validation
        txn, errors = validate(decoded, now=NOW)
        assert txn is None and errors


def test_same_seed_gives_the_same_events():
    first = new_transaction(random.Random(5), NOW, ACCOUNTS)
    second = new_transaction(random.Random(5), NOW, ACCOUNTS)
    assert first == second


def test_cli_parses_commands_and_defaults():
    parser = build_parser()
    args = parser.parse_args(["produce", "--count", "10", "--seed", "42"])
    assert args.command == "produce" and args.count == 10 and args.seed == 42
    assert parser.parse_args(["freshness"]).max_age_seconds == 300
    assert parser.parse_args(["features", "--out", "x.csv"]).out == "x.csv"

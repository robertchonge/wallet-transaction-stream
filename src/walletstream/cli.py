"""Command line interface: `python -m walletstream <command>`."""
import argparse


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="walletstream", description="Wallet Transaction Stream")
    sub = parser.add_subparsers(dest="command", required=True)

    sub.add_parser("topics", help="create the Kafka topics")

    produce = sub.add_parser("produce", help="publish synthetic events")
    produce.add_argument("--count", type=int, default=1000)
    produce.add_argument("--rate", type=float, default=50, help="events per second")
    produce.add_argument("--bad-ratio", type=float, default=0.05, help="share of malformed events")
    produce.add_argument("--dup-ratio", type=float, default=0.02, help="share of duplicated events")
    produce.add_argument("--accounts", type=int, default=200)
    produce.add_argument("--seed", type=int, default=None, help="seed for a repeatable run")

    sub.add_parser("consume", help="validate events and load them into PostgreSQL")

    fresh = sub.add_parser("freshness", help="fail when the newest record is too old")
    fresh.add_argument("--max-age-seconds", type=int, default=300)

    feats = sub.add_parser("features", help="export per-account features to CSV")
    feats.add_argument("--as-of", help="ISO timestamp, default: now (UTC)")
    feats.add_argument("--window-hours", type=int, default=24)
    feats.add_argument("--out", default="features.csv")
    return parser


def main(argv=None) -> int:
    args = build_parser().parse_args(argv)

    # Imports are lazy so that `--help` and the unit tests do not need Kafka or Postgres.
    if args.command == "topics":
        from .admin import create_topics
        create_topics()
    elif args.command == "produce":
        from .producer import run
        run(args.count, args.rate, args.bad_ratio, args.dup_ratio, args.accounts, args.seed)
    elif args.command == "consume":
        from .consumer import run
        run()
    elif args.command == "freshness":
        from .checks import check_freshness
        return check_freshness(args.max_age_seconds)
    elif args.command == "features":
        from .export import export_features
        export_features(args.as_of, args.window_hours, args.out)
    return 0

# Wallet Transaction Stream

[![tests](https://github.com/robertchonge/wallet-transaction-stream/actions/workflows/ci.yml/badge.svg)](https://github.com/robertchonge/wallet-transaction-stream/actions/workflows/ci.yml)
![Python](https://img.shields.io/badge/python-3.10%2B-blue)
![License](https://img.shields.io/badge/license-MIT-green)

A Kafka to PostgreSQL streaming pipeline for mobile-wallet style payments. Events are validated as they arrive, bad records are quarantined in a dead-letter topic, good records are loaded idempotently, and the clean data is turned into per-account features for fraud and anomaly models.

The data is synthetic. The goal is to show the engineering that makes a stream trustworthy: ordering, delivery guarantees, data quality gates, replay safety, monitoring and point-in-time features.

## Contents

- [What it does](#what-it-does)
- [Architecture](#architecture)
- [Quick start](#quick-start)
- [Check that it works](#check-that-it-works)
- [Data quality rules](#data-quality-rules)
- [Reliability and failure handling](#reliability-and-failure-handling)
- [Features for ML](#features-for-ml)
- [Configuration](#configuration)
- [Project structure](#project-structure)
- [Development and tests](#development-and-tests)
- [Limitations and roadmap](#limitations-and-roadmap)

## What it does

| Stage | Behaviour |
| --- | --- |
| Ingest | A producer publishes JSON events keyed by account id, so each account's events stay in order |
| Validate | Every event is checked for required fields, types, amount range, currency, channel and timestamp |
| Quarantine | Rejected events go to `transactions.dlq` with the reasons and their source topic, partition and offset |
| Load | Valid events are inserted into PostgreSQL with `ON CONFLICT DO NOTHING`, so replays and duplicates are harmless |
| Monitor | The consumer logs counts and consumer lag; a freshness check fails when data stops arriving |
| Prepare | SQL views and a CSV export produce per-account features without leaking future data |

## Architecture

```mermaid
flowchart LR
  P[Producer<br/>synthetic wallet events] -->|key = account_id| T[(Kafka topic<br/>transactions<br/>3 partitions)]
  T --> C[Consumer<br/>validate and batch]
  C -->|valid: idempotent insert| DB[(PostgreSQL<br/>transactions)]
  C -->|invalid| D[(Kafka topic<br/>transactions.dlq)]
  DB --> V[SQL views<br/>24h activity, hourly volume]
  DB --> E[Feature export<br/>point-in-time CSV]
  DB --> F[Freshness check<br/>alerting]
```

A deeper walk-through, including a table of failure scenarios, is in [docs/architecture.md](docs/architecture.md).

## Quick start

You need Docker with Docker Compose. Nothing else is required.

```bash
git clone https://github.com/robertchonge/wallet-transaction-stream.git
cd wallet-transaction-stream

docker compose up -d --build      # Kafka, PostgreSQL, topic creation and the consumer
docker compose run --rm cli produce --count 2000 --rate 100
```

The producer sends 2,000 events at about 100 per second. Around 5% are deliberately malformed and 2% are duplicates, so every path in the pipeline gets exercised.

`make up`, `make demo`, `make logs`, `make dlq`, `make psql`, `make freshness`, `make features`, `make test` and `make down` wrap the same commands.

## Check that it works

**Follow the consumer.** It logs a summary every 10 seconds, for example (numbers vary from run to run):

```text
read=2000 inserted=1853 duplicates=41 invalid=106 lag=0
```

- `inserted` counts new rows, `duplicates` counts events skipped because the `txn_id` already existed, and `invalid` counts events sent to the dead-letter topic.
- `lag=0` means the consumer has caught up with the topic.

**Query the data.**

```bash
make psql
```

```sql
SELECT count(*) FROM transactions;
SELECT * FROM v_account_activity_24h ORDER BY txn_count DESC LIMIT 5;
```

More queries, including a large-payment check and a late-event check, are in [examples/queries.sql](examples/queries.sql).

**Read the rejected messages.**

```bash
make dlq
```

Each message contains the list of `errors`, the original `raw` payload and its `source` position.

**Check freshness.**

```bash
make freshness        # prints OK or FAIL and sets the exit status
```

**Try a failure.** Stop the consumer, produce more events, watch the lag grow, then start the consumer again. It catches up and creates no duplicates. Commands for this and for replaying history are in [docs/operations.md](docs/operations.md).

## Data quality rules

Rules live in [`validation.py`](src/walletstream/validation.py) as a pure function.

| Field | Rule |
| --- | --- |
| `txn_id`, `account_id`, `merchant_category` | Present, a string, at most 64 characters |
| `amount` | Numeric and finite, greater than 0, at most 50,000 |
| `currency` | One of `USD`, `ZWG`, `ZAR` |
| `channel` | One of `mobile`, `pos`, `web`, `agent` |
| `event_time` | Valid ISO 8601; naive values are read as UTC; not more than 5 minutes in the future |
| Payload | Must be a JSON object |

## Reliability and failure handling

| Concern | Decision | Why |
| --- | --- | --- |
| Ordering | Message key is `account_id` | Kafka orders messages only within a partition |
| Durability | Producer uses `acks=all` and `enable.idempotence=true` | Retries cannot create duplicates and writes survive a broker failure |
| Delivery | Offsets are committed manually, after the database write and the dead-letter flush | A crash causes a replay, not data loss (at-least-once) |
| Duplicates | `INSERT ... ON CONFLICT (txn_id) DO NOTHING` | Replays and re-sent events leave the table unchanged |
| Bad records | Dead-letter topic with reasons and source offset | Nothing is dropped silently and nothing blocks the stream |
| Database outage | The consumer stops and Docker restarts it | Uncommitted offsets mean nothing is skipped |
| Lineage | Every row stores `source_partition` and `source_offset` | Any row can be traced to its Kafka message |
| Silent failures | Freshness check and consumer lag logging | A quiet pipeline is detected, not assumed healthy |

## Features for ML

[`features.py`](src/walletstream/features.py) computes rolling per-account features: transaction count, total, average and maximum amount, amount standard deviation, number of distinct merchant categories and the share of night-time transactions.

It uses only events with `event_time <= as_of`, so the same code builds training data and scores live data without leaking the future into the model.

```bash
docker compose run --rm cli features --as-of 2026-12-01T12:00:00Z --out /out/features.csv
```

The file appears in `./out/features.csv`.

## Configuration

Settings are environment variables with sensible local defaults. Docker Compose sets the ones that differ inside containers.

| Variable | Default | Purpose |
| --- | --- | --- |
| `KAFKA_BOOTSTRAP` | `localhost:9092` | Kafka address (`kafka:29092` inside Docker) |
| `TXN_TOPIC` | `transactions` | Main topic |
| `TXN_DLQ_TOPIC` | `transactions.dlq` | Dead-letter topic |
| `CONSUMER_GROUP` | `wallet-loader` | Consumer group id |
| `BATCH_SIZE` | `100` | Messages per consume call |
| `METRICS_INTERVAL_S` | `10` | Seconds between metric log lines |
| `DATABASE_URL` | `postgresql://pipeline:pipeline@localhost:5432/pipeline` | PostgreSQL connection |

## Project structure

```text
src/walletstream/
  validation.py   data quality rules (pure, unit tested)
  models.py       the Transaction type
  features.py     point-in-time feature computation
  generator.py    synthetic and deliberately broken events
  producer.py     idempotent Kafka producer
  consumer.py     consume, validate, load, dead-letter, commit, lag
  sink.py         idempotent PostgreSQL insert and connection retry
  dlq.py          dead-letter payload builder
  retry.py        exponential backoff
  admin.py        topic creation
  checks.py       freshness check
  export.py       feature export to CSV
  cli.py          command line entry point
sql/init.sql      table, indexes and views
examples/         useful SQL queries
docs/             architecture and operations guides
tests/            unit tests
```

## Development and tests

```bash
python -m venv .venv && source .venv/bin/activate
pip install -r requirements-dev.txt
python -m pytest -q
```

The tests cover the validation rules, the feature logic including the point-in-time rule, retry with backoff, the dead-letter payload, the event generator and the command line parser. They need neither Kafka nor a database, and they run in CI on every push.

To run the services outside Docker, copy `.env.example` to `.env`, start Kafka and PostgreSQL with `docker compose up -d kafka postgres` and use `PYTHONPATH=src python -m walletstream <command>`.

## Limitations and roadmap

- Events are JSON. A schema registry with Avro or Protobuf would enforce compatibility between producers and consumers.
- The Compose stack uses one broker and one consumer. A production setup needs a replication factor of 3, several consumers in the group and partition counts sized to the load.
- Dead-lettered messages can repeat after a crash, because the dead-letter write is at-least-once too.
- Next steps: windowed aggregations with Spark Structured Streaming or Flink, Prometheus and Grafana dashboards for lag and throughput, and a scoring service that reads the features.

## Licence

MIT. See [LICENSE](LICENSE).

# Architecture

## Data flow

1. **Producer** publishes JSON wallet events to the `transactions` topic. The message key is the
   account id, so all events for one account go to one partition and stay in order.
2. **Consumer** reads batches, decodes and validates each event.
3. **Valid events** are written to PostgreSQL in one batch with `INSERT ... ON CONFLICT (txn_id) DO NOTHING`.
4. **Invalid events** are published to `transactions.dlq` with the reasons and their original
   topic, partition and offset.
5. Only after both writes succeed does the consumer **commit its Kafka offsets**.
6. SQL views and the feature export read from PostgreSQL.

## Components

| Component | Module | Responsibility |
| --- | --- | --- |
| Validation | `validation.py` | Pure rules for fields, types, ranges and timestamps |
| Generator | `generator.py` | Synthetic events, including malformed ones, with a seedable random generator |
| Producer | `producer.py` | Idempotent producer (`acks=all`), keyed by account |
| Consumer | `consumer.py` | Batch consume, validate, load, dead-letter, manual commit, lag logging |
| Sink | `sink.py` | Idempotent PostgreSQL insert, connection retry with backoff |
| Features | `features.py`, `export.py` | Point-in-time per-account features and CSV export |
| Checks | `checks.py` | Freshness check that exits non-zero for alerting |

## Failure scenarios

| What fails | What happens | Why the data stays correct |
| --- | --- | --- |
| Consumer crashes after the database write but before the offset commit | Messages are read again after restart | The idempotent insert skips rows that already exist |
| PostgreSQL is unavailable | The consumer stops; Docker restarts it (`restart: on-failure`) | Offsets were not committed, so nothing is skipped |
| A message is not valid JSON or breaks a rule | It goes to `transactions.dlq` with the reasons | One bad record never blocks the stream |
| The producer retries a send | The idempotent producer prevents a duplicate write | Broker-side sequence numbers detect the repeat |
| The same event is published twice | The second copy is counted as a duplicate | `txn_id` is the primary key |
| An event arrives late | It is stored with its real `event_time` | Features use `event_time`, not arrival time |
| The consumer crashes after the DLQ write but before the offset commit | The rejected message can reach the DLQ twice | The DLQ is at-least-once; the source offset in the payload lets you deduplicate |

## Why these choices

- **Manual offset commits** make the commit point explicit: an offset is committed only once the
  data it covers is safely stored.
- **Validation as a pure function** keeps the rules easy to test and to extend.
- **Source partition and offset on every row** give lineage: any row can be traced to its Kafka message.
- **Point-in-time features** use the same rule for training data and live scoring, so a model is
  never trained on information from the future.

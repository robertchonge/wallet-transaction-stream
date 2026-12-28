# Operations guide

Commands assume the Docker Compose stack from the README is running.

## Check consumer lag and group state

```bash
docker exec wallet-kafka /opt/kafka/bin/kafka-consumer-groups.sh \
  --bootstrap-server kafka:29092 --describe --group wallet-loader
```

The `LAG` column shows messages not yet processed. The consumer also logs total lag every 10 seconds.

## Inspect rejected messages

```bash
make dlq
```

Each message holds `errors`, the original `raw` payload and `source` (topic, partition, offset).

## Check data freshness

```bash
make freshness
```

The command prints `OK` or `FAIL` and sets the exit status, so it can run from cron or a CI job.

## Replay from the beginning

Stop the consumer first, then reset the group's offsets and restart it:

```bash
docker compose stop consumer
docker exec wallet-kafka /opt/kafka/bin/kafka-consumer-groups.sh \
  --bootstrap-server kafka:29092 --group wallet-loader --topic transactions \
  --reset-offsets --to-earliest --execute
docker compose start consumer
```

Replaying is safe because inserts are idempotent: rows that already exist are skipped.

## Export features as of a past moment

```bash
docker compose run --rm cli features --as-of 2026-12-01T12:00:00Z --out /out/features_asof.csv
```

Only events up to that timestamp are used.

## Troubleshooting

| Symptom | Likely cause | Fix |
| --- | --- | --- |
| Consumer keeps restarting | PostgreSQL is not ready or credentials differ | `docker compose logs consumer postgres` |
| `lag` keeps growing | The producer is faster than one consumer | Start more consumers in the same group, up to the partition count (3) |
| `freshness` reports FAIL | Nothing is arriving, or the consumer is stopped | Check `docker compose ps` and the consumer logs |
| Host tools cannot connect to Kafka | Wrong listener | From your machine use `localhost:9092`; inside Docker use `kafka:29092` |

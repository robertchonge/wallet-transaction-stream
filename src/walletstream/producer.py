"""Publish synthetic wallet events to Kafka.

A configurable share of events is malformed or duplicated, so the validation,
dead-letter and idempotency paths can be seen working.
"""
import json
import logging
import random
import time
from datetime import datetime, timezone

from confluent_kafka import Producer

from .config import Settings
from .generator import corrupt, new_transaction

log = logging.getLogger("walletstream.producer")


def run(count=1000, rate=50.0, bad_ratio=0.05, dup_ratio=0.02, accounts=200, seed=None):
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    cfg = Settings()
    rng = random.Random(seed)
    account_ids = [f"ACC{i:05d}" for i in range(1, accounts + 1)]
    producer = Producer(
        {
            "bootstrap.servers": cfg.bootstrap_servers,
            "acks": "all",
            "enable.idempotence": True,
            "linger.ms": 20,
        }
    )
    failures = 0

    def on_delivery(err, msg):
        nonlocal failures
        if err is not None:
            failures += 1
            log.error("delivery failed: %s", err)

    last_valid = None
    for i in range(count):
        record = new_transaction(rng, datetime.now(timezone.utc), account_ids)
        if last_valid is not None and rng.random() < dup_ratio:
            record = last_valid  # re-send an earlier event: same txn_id
        else:
            last_valid = record

        if rng.random() < bad_ratio:
            payload = corrupt(rng, record)
        else:
            payload = json.dumps(record).encode("utf-8")

        # Keying by account keeps one account's events in order on a single partition.
        producer.produce(cfg.topic, key=record["account_id"].encode(), value=payload, on_delivery=on_delivery)
        producer.poll(0)
        if rate > 0:
            time.sleep(1.0 / rate)
        if (i + 1) % 500 == 0:
            log.info("sent %s events", i + 1)

    producer.flush(30)
    log.info("done: %s events sent, %s delivery failures", count, failures)

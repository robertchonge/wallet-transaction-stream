"""PostgreSQL sink with an idempotent insert."""
import logging

import psycopg2
from psycopg2.extras import execute_values

from .retry import retry

log = logging.getLogger("walletstream.sink")

INSERT_SQL = """
INSERT INTO transactions
    (txn_id, account_id, amount, currency, merchant_category, channel,
     event_time, source_partition, source_offset)
VALUES %s
ON CONFLICT (txn_id) DO NOTHING
"""


def connect(dsn):
    """Connect to Postgres, retrying with backoff while the database starts up."""
    return retry(
        lambda: psycopg2.connect(dsn),
        attempts=6,
        exceptions=(psycopg2.OperationalError,),
        on_retry=lambda n, exc, delay: log.warning(
            "database not ready (attempt %s), retrying in %.1fs", n, delay
        ),
    )


def insert_batch(conn, records):
    """Insert `(Transaction, partition, offset)` tuples; return how many rows were new."""
    if not records:
        return 0
    rows = [
        (t.txn_id, t.account_id, t.amount, t.currency, t.merchant_category,
         t.channel, t.event_time, partition, offset)
        for t, partition, offset in records
    ]
    try:
        with conn.cursor() as cur:
            execute_values(cur, INSERT_SQL, rows, page_size=len(rows))
            inserted = cur.rowcount
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    return inserted

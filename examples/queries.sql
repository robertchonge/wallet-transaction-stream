-- Run inside psql: make psql

-- 1. How many transactions have been loaded?
SELECT count(*) FROM transactions;

-- 2. Most active accounts in the last 24 hours
SELECT * FROM v_account_activity_24h ORDER BY txn_count DESC LIMIT 10;

-- 3. Unusually large payments (more than five times the account average)
SELECT t.txn_id, t.account_id, t.amount, a.avg_amount
FROM transactions t
JOIN v_account_activity_24h a USING (account_id)
WHERE t.amount > 5 * a.avg_amount
ORDER BY t.amount DESC
LIMIT 10;

-- 4. Volume by hour, currency and channel
SELECT * FROM v_hourly_volume ORDER BY hour DESC, total_amount DESC LIMIT 20;

-- 5. Late-arriving events: loaded more than five minutes after they happened
SELECT txn_id, event_time, ingested_at, ingested_at - event_time AS delay
FROM transactions
WHERE ingested_at - event_time > INTERVAL '5 minutes'
ORDER BY delay DESC
LIMIT 10;

-- 6. Trace a row back to its Kafka message
SELECT txn_id, source_partition, source_offset FROM transactions LIMIT 5;

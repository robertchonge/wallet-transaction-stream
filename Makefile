COMPOSE=docker compose

.PHONY: up demo logs dlq psql freshness features test down

up:            ## start Kafka, PostgreSQL and the consumer
	$(COMPOSE) up -d --build

demo:          ## send 2,000 synthetic events (about 5% malformed, 2% duplicated)
	$(COMPOSE) run --rm cli produce --count 2000 --rate 100

logs:          ## follow the consumer logs
	$(COMPOSE) logs -f consumer

dlq:           ## show rejected messages from the dead-letter topic
	docker exec wallet-kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server kafka:29092 --topic transactions.dlq --from-beginning --max-messages 5 --timeout-ms 10000

psql:          ## open a SQL shell
	docker exec -it wallet-postgres psql -U pipeline -d pipeline

freshness:     ## fail if the newest record is older than five minutes
	$(COMPOSE) run --rm cli freshness --max-age-seconds 300

features:      ## export per-account features to out/features.csv
	$(COMPOSE) run --rm cli features --out /out/features.csv

test:          ## run the unit tests locally
	python -m pytest -q

down:          ## stop everything and delete the data volume
	$(COMPOSE) down -v

from confluent_kafka.admin import AdminClient, NewTopic

from .config import Settings


def create_topics():
    """Create the main topic (3 partitions) and the dead-letter topic (1 partition)."""
    cfg = Settings()
    admin = AdminClient({"bootstrap.servers": cfg.bootstrap_servers})
    topics = [
        NewTopic(cfg.topic, num_partitions=3, replication_factor=1),
        NewTopic(cfg.dlq_topic, num_partitions=1, replication_factor=1),
    ]
    for name, future in admin.create_topics(topics).items():
        try:
            future.result()
            print(f"created topic {name}")
        except Exception as exc:  # confluent_kafka raises KafkaException
            if "TOPIC_ALREADY_EXISTS" in str(exc):
                print(f"topic {name} already exists")
            else:
                raise

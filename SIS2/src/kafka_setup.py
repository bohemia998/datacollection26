"""
Kafka helpers: broker connectivity check and topic creation.

Run on its own to (re)create / describe the topic:
    python -m src.kafka_setup
"""
from __future__ import annotations

from confluent_kafka import KafkaException
from confluent_kafka.admin import AdminClient, NewTopic

from src import config

logger = config.get_logger("kafka")


class KafkaUnavailableError(RuntimeError):
    """Raised when the Kafka broker cannot be reached."""


def get_admin_client() -> AdminClient:
    return AdminClient({"bootstrap.servers": config.KAFKA_BOOTSTRAP_SERVERS})


def check_broker_connection(timeout: float | None = None) -> dict:
    """Ask the broker for cluster metadata. Raises KafkaUnavailableError on failure."""
    timeout = timeout or config.KAFKA_CONNECT_TIMEOUT_SEC
    admin = get_admin_client()
    try:
        metadata = admin.list_topics(timeout=timeout)
    except KafkaException as exc:
        raise KafkaUnavailableError(
            f"Cannot connect to Kafka broker at {config.KAFKA_BOOTSTRAP_SERVERS}. "
            "Is it running? Start it with:  docker compose up -d"
        ) from exc
    brokers = {b.id: f"{b.host}:{b.port}" for b in metadata.brokers.values()}
    logger.info("Connected to Kafka cluster, brokers: %s", brokers)
    return {"brokers": brokers, "topics": sorted(metadata.topics)}


def create_topic(
    topic: str | None = None,
    partitions: int | None = None,
    replication: int | None = None,
) -> None:
    """Create the topic if it does not exist yet (idempotent)."""
    topic = topic or config.KAFKA_TOPIC
    partitions = partitions or config.KAFKA_TOPIC_PARTITIONS
    replication = replication or config.KAFKA_TOPIC_REPLICATION
    admin = get_admin_client()

    existing = admin.list_topics(timeout=config.KAFKA_CONNECT_TIMEOUT_SEC).topics
    if topic in existing:
        logger.info(
            "Topic '%s' already exists (%d partitions) - reusing it",
            topic, len(existing[topic].partitions),
        )
        return

    new_topic = NewTopic(
        topic,
        num_partitions=partitions,
        replication_factor=replication,
        config={"retention.ms": str(7 * 24 * 3600 * 1000)},  # keep messages 7 days
    )
    futures = admin.create_topics([new_topic])
    for name, future in futures.items():
        try:
            future.result()  # blocks until the broker confirms
            logger.info(
                "Topic '%s' created (partitions=%d, replication=%d)", name, partitions, replication
            )
        except KafkaException as exc:
            # TOPIC_ALREADY_EXISTS can happen if two processes race - not an error
            if "TOPIC_ALREADY_EXISTS" in str(exc):
                logger.info("Topic '%s' already exists", name)
            else:
                raise


def describe_topic(topic: str | None = None) -> dict:
    """Return partition information for the topic (used in reports)."""
    topic = topic or config.KAFKA_TOPIC
    metadata = get_admin_client().list_topics(topic=topic, timeout=config.KAFKA_CONNECT_TIMEOUT_SEC)
    info = metadata.topics.get(topic)
    if info is None or info.error is not None:
        return {"topic": topic, "exists": False}
    return {
        "topic": topic,
        "exists": True,
        "partitions": len(info.partitions),
        "replicas_per_partition": {p.id: len(p.replicas) for p in info.partitions.values()},
    }


def main() -> None:
    try:
        check_broker_connection()
    except KafkaUnavailableError as exc:
        logger.error("%s", exc)
        raise SystemExit(1)
    create_topic()
    logger.info("Topic description: %s", describe_topic())


if __name__ == "__main__":
    main()

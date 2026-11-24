"""
Stage 2a - Kafka Producer.

Reads the raw API records (data/raw_artworks.json) and publishes every record
as one JSON message to the Kafka topic.

    key     = artwork id (bytes)  -> the same artwork always goes to the same partition
    value   = the API record serialised with json.dumps(...).encode("utf-8")
    headers = run_id, source, produced_at  (metadata about the message)

Delivery is confirmed asynchronously by the broker through `on_delivery`
callbacks; only confirmed messages are counted as "published".

Run on its own:  python -m src.producer
"""
from __future__ import annotations

import argparse
import json
import time
import uuid
from typing import Any

from confluent_kafka import KafkaError, KafkaException, Message, Producer

from src import config
from src.kafka_setup import KafkaUnavailableError, check_broker_connection, create_topic
from src.utils import load_json, save_json, utc_now_iso

logger = config.get_logger("producer")


def serialize(record: dict[str, Any]) -> bytes:
    """Python dict -> JSON text -> UTF-8 bytes (what Kafka actually stores)."""
    return json.dumps(record, ensure_ascii=False).encode("utf-8")


class DeliveryTracker:
    """Counts broker acknowledgements reported by the delivery callback."""

    def __init__(self) -> None:
        self.delivered = 0
        self.failed = 0
        self.errors: list[dict[str, str]] = []
        self.partition_counts: dict[int, int] = {}

    def __call__(self, err: KafkaError | None, msg: Message) -> None:
        key = msg.key().decode("utf-8") if msg.key() else None
        if err is not None:
            self.failed += 1
            self.errors.append({"key": key, "error": str(err)})
            logger.error("Delivery failed for key=%s: %s", key, err)
            return
        self.delivered += 1
        self.partition_counts[msg.partition()] = self.partition_counts.get(msg.partition(), 0) + 1


def build_producer() -> Producer:
    return Producer(
        {
            "bootstrap.servers": config.KAFKA_BOOTSTRAP_SERVERS,
            "client.id": "aic-artworks-producer",
            "acks": "all",  # wait until the broker has stored the message
            "enable.idempotence": True,  # no duplicates caused by internal retries
            "retries": 5,
            "linger.ms": 20,  # small batching for throughput
            "message.timeout.ms": 30000,
        }
    )


def produce(records: list[dict[str, Any]] | None = None) -> dict[str, Any]:
    """Publish all raw records to Kafka and return a summary dictionary."""
    config.ensure_directories()
    if records is None:
        records = load_json(config.RAW_JSON_PATH)

    check_broker_connection()  # fail fast with a clear message if Kafka is down
    create_topic()

    run_id = uuid.uuid4().hex[:12]
    producer = build_producer()
    tracker = DeliveryTracker()
    skipped: list[dict[str, Any]] = []
    started = time.perf_counter()
    logger.info(
        "Publishing %d records to topic '%s' (run_id=%s)", len(records), config.KAFKA_TOPIC, run_id
    )

    for position, record in enumerate(records):
        try:
            value = serialize(record)
        except (TypeError, ValueError) as exc:  # e.g. non-serialisable value
            skipped.append({"position": position, "error": str(exc)})
            logger.error("Record #%d could not be serialised: %s", position, exc)
            continue

        key = str(record.get("id", f"no-id-{position}")).encode("utf-8")
        headers = [
            ("run_id", run_id.encode()),
            ("source", b"api.artic.edu"),
            ("produced_at", utc_now_iso().encode()),
        ]
        while True:
            try:
                producer.produce(
                    config.KAFKA_TOPIC, key=key, value=value, headers=headers,
                    on_delivery=tracker,
                )
                break
            except BufferError:
                # local queue is full -> let the client send what it has, then retry
                producer.poll(1.0)
            except KafkaException as exc:
                skipped.append({"position": position, "error": str(exc)})
                logger.error("Record #%d could not be produced: %s", position, exc)
                break
        producer.poll(0)  # trigger delivery callbacks

        if (position + 1) % 200 == 0:
            logger.info("  queued %d / %d messages", position + 1, len(records))

    remaining = producer.flush(30)  # wait for all acknowledgements
    if remaining:
        logger.error("%d messages were still undelivered after flush timeout", remaining)

    summary = {
        "run_id": run_id,
        "topic": config.KAFKA_TOPIC,
        "bootstrap_servers": config.KAFKA_BOOTSTRAP_SERVERS,
        "records_read": len(records),
        "messages_attempted": len(records) - len(skipped),
        "messages_published": tracker.delivered,  # confirmed by the broker
        "messages_failed": tracker.failed + len(skipped) + remaining,
        "messages_per_partition": dict(sorted(tracker.partition_counts.items())),
        "errors": (tracker.errors + skipped)[:50],
        "duration_sec": round(time.perf_counter() - started, 2),
        "finished_at": utc_now_iso(),
    }
    save_json(summary, config.PRODUCER_SUMMARY_PATH)
    logger.info(
        "PRODUCER DONE: published=%d failed=%d per_partition=%s (%.2fs)",
        summary["messages_published"], summary["messages_failed"],
        summary["messages_per_partition"], summary["duration_sec"],
    )
    return summary


def main() -> None:
    argparse.ArgumentParser(description="Publish raw AIC records to Kafka").parse_args()
    try:
        produce()
    except KafkaUnavailableError as exc:
        logger.error("%s", exc)
        raise SystemExit(1)


if __name__ == "__main__":
    main()

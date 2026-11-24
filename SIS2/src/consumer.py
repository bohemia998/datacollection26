"""
Stage 2b - Kafka Consumer.

Subscribes to the topic, deserialises every JSON message back into a Python
dict, performs a basic structural check and stores the received records in
data/kafka/consumed_records.json for the validation stage.

Termination condition (the stream is finite, so the consumer must stop):
    1. the expected number of messages has been consumed   (--expected N), or
    2. no new message arrived for IDLE_TIMEOUT seconds      (--idle-timeout), or
    3. the maximum runtime was reached                      (--max-runtime), or
    4. the user pressed Ctrl+C.

Offsets are committed manually after the records are processed, so a second
run of the same consumer group does not read the same messages again.

Run on its own (e.g. in a second terminal, before starting the producer):
    python -m src.consumer --idle-timeout 30
"""
from __future__ import annotations

import argparse
import json
import time
from typing import Any

from confluent_kafka import Consumer, KafkaError, KafkaException, Message

from src import config
from src.kafka_setup import KafkaUnavailableError, check_broker_connection
from src.utils import save_json, utc_now_iso

logger = config.get_logger("consumer")


class MessageProcessingError(ValueError):
    """A message could not be turned into a usable record."""


def deserialize(raw_value: bytes | None) -> dict[str, Any]:
    """UTF-8 bytes -> JSON text -> Python dict, with structural checks."""
    if raw_value is None:
        raise MessageProcessingError("empty message value")
    try:
        record = json.loads(raw_value.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise MessageProcessingError(f"invalid JSON: {exc}") from exc
    if not isinstance(record, dict):
        raise MessageProcessingError(f"expected a JSON object, got {type(record).__name__}")
    if "id" not in record:
        raise MessageProcessingError("record has no 'id' field")
    return record


def header_value(msg: Message, name: str) -> str | None:
    for key, value in msg.headers() or []:
        if key == name and value is not None:
            return value.decode("utf-8")
    return None


def build_consumer(group_id: str) -> Consumer:
    return Consumer(
        {
            "bootstrap.servers": config.KAFKA_BOOTSTRAP_SERVERS,
            "group.id": group_id,
            "auto.offset.reset": "earliest",  # new group -> start from the oldest message
            "enable.auto.commit": False,  # we commit only after processing
            "session.timeout.ms": 10000,
        }
    )


def consume(
    expected: int | None = None,
    run_id: str | None = None,
    idle_timeout: float | None = None,
    max_runtime: float | None = None,
    group_id: str | None = None,
) -> dict[str, Any]:
    """Consume messages until a termination condition is met; return a summary."""
    config.ensure_directories()
    idle_timeout = idle_timeout or config.KAFKA_CONSUMER_IDLE_TIMEOUT_SEC
    max_runtime = max_runtime or config.KAFKA_CONSUMER_MAX_RUNTIME_SEC
    group_id = group_id or config.KAFKA_GROUP_ID

    check_broker_connection()
    consumer = build_consumer(group_id)
    consumer.subscribe(
        [config.KAFKA_TOPIC],
        on_assign=lambda _c, parts: logger.info(
            "Assigned partitions: %s", [p.partition for p in parts]
        ),
    )

    records: list[dict[str, Any]] = []
    errors: list[dict[str, Any]] = []
    skipped_other_runs = 0
    received_total = 0
    stop_reason = "unknown"
    started = time.perf_counter()
    last_message_at = time.perf_counter()
    logger.info(
        "Consuming from '%s' (group=%s, expected=%s, run_id filter=%s, idle timeout=%ss)",
        config.KAFKA_TOPIC, group_id, expected, run_id, idle_timeout,
    )

    try:
        while True:
            if expected is not None and len(records) + len(errors) >= expected:
                stop_reason = f"expected number of messages reached ({expected})"
                break
            if time.perf_counter() - started > max_runtime:
                stop_reason = f"max runtime of {max_runtime}s reached"
                break
            if time.perf_counter() - last_message_at > idle_timeout:
                stop_reason = f"no new messages for {idle_timeout}s"
                break

            msg = consumer.poll(1.0)
            if msg is None:
                continue
            if msg.error():
                if msg.error().code() == KafkaError._PARTITION_EOF:
                    continue
                logger.error("Kafka error: %s", msg.error())
                errors.append({"stage": "kafka", "error": str(msg.error())})
                continue

            last_message_at = time.perf_counter()
            received_total += 1
            msg_run_id = header_value(msg, "run_id")
            if run_id is not None and msg_run_id != run_id:
                skipped_other_runs += 1  # message from an older pipeline run
                continue

            try:
                record = deserialize(msg.value())
            except MessageProcessingError as exc:
                errors.append(
                    {
                        "stage": "deserialization",
                        "partition": msg.partition(),
                        "offset": msg.offset(),
                        "error": str(exc),
                        "raw_value": (msg.value() or b"")[:300].decode("utf-8", "replace"),
                    }
                )
                logger.warning("Bad message at partition %d offset %d: %s",
                               msg.partition(), msg.offset(), exc)
                continue

            # keep Kafka metadata for traceability (removed before validation)
            record["_kafka"] = {
                "partition": msg.partition(),
                "offset": msg.offset(),
                "key": msg.key().decode("utf-8") if msg.key() else None,
                "run_id": msg_run_id,
                "produced_at": header_value(msg, "produced_at"),
            }
            records.append(record)
            if len(records) % 200 == 0:
                logger.info("  consumed %d messages", len(records))
                consumer.commit(asynchronous=False)
    except KeyboardInterrupt:
        stop_reason = "interrupted by user"
    except KafkaException as exc:
        stop_reason = f"Kafka exception: {exc}"
        logger.error("Consumer stopped because of a Kafka error: %s", exc)
    finally:
        try:
            if records:
                consumer.commit(asynchronous=False)
        except KafkaException as exc:
            # _NO_OFFSET = everything was already committed inside the loop -> not an error
            if exc.args and getattr(exc.args[0], "code", lambda: None)() != KafkaError._NO_OFFSET:
                logger.warning("Final commit failed: %s", exc)
        consumer.close()

    summary = {
        "topic": config.KAFKA_TOPIC,
        "group_id": group_id,
        "run_id_filter": run_id,
        "messages_received": received_total,
        "messages_consumed": len(records),  # successfully deserialised & processed
        "messages_failed": len(errors),
        "messages_skipped_other_runs": skipped_other_runs,
        "stop_reason": stop_reason,
        "duration_sec": round(time.perf_counter() - started, 2),
        "finished_at": utc_now_iso(),
    }

    if records or errors:  # dead-letter file: one JSON line per message that failed
        config.CONSUMER_ERRORS_PATH.write_text(
            "\n".join(json.dumps(e, ensure_ascii=False) for e in errors), encoding="utf-8"
        )
    if records:
        save_json(records, config.CONSUMED_RECORDS_PATH)
        save_json(summary, config.CONSUMER_SUMMARY_PATH)
    else:
        # keep the results of the last successful run untouched
        save_json(summary, config.KAFKA_DIR / "consumer_summary_empty_run.json")
        logger.warning(
            "No new messages were consumed - previous %s was kept unchanged. "
            "(Offsets of group '%s' are already committed; run the producer first.)",
            config.CONSUMED_RECORDS_PATH.name, group_id,
        )
    logger.info(
        "CONSUMER DONE: consumed=%d failed=%d skipped_other_runs=%d stop_reason='%s' (%.2fs)",
        summary["messages_consumed"], summary["messages_failed"],
        skipped_other_runs, stop_reason, summary["duration_sec"],
    )
    return summary


def main() -> None:
    parser = argparse.ArgumentParser(description="Consume AIC records from Kafka")
    parser.add_argument("--expected", type=int, default=None,
                        help="stop after this many messages")
    parser.add_argument("--run-id", default=None,
                        help="only keep messages produced by this producer run")
    parser.add_argument("--idle-timeout", type=float, default=config.KAFKA_CONSUMER_IDLE_TIMEOUT_SEC,
                        help="stop after N seconds without new messages (default: %(default)s)")
    parser.add_argument("--max-runtime", type=float, default=config.KAFKA_CONSUMER_MAX_RUNTIME_SEC)
    parser.add_argument("--group-id", default=config.KAFKA_GROUP_ID)
    args = parser.parse_args()
    try:
        consume(args.expected, args.run_id, args.idle_timeout, args.max_runtime, args.group_id)
    except KafkaUnavailableError as exc:
        logger.error("%s", exc)
        raise SystemExit(1)


if __name__ == "__main__":
    main()

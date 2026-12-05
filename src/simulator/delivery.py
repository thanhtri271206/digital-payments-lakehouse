"""Bounded Kafka publication with explicit acknowledgement accounting."""

import argparse
import json
import math
import os
from pathlib import Path


class DeliveryError(RuntimeError):
    """Safe delivery counts; does not disclose payloads, endpoints or client errors."""


def write_outbox(events, path):
    """Exclusive durable artifact, created after required G0 export, before Kafka."""
    serialized = json.dumps(events, default=str)
    with Path(path).open("x", encoding="utf-8") as target:
        target.write(serialized)
        target.flush()
        os.fsync(target.fileno())


def read_outbox(path):
    with Path(path).open(encoding="utf-8") as source:
        events = json.load(source)
    if not isinstance(events, list) or any(
        not isinstance(event, dict)
        or any(
            not isinstance(event.get(k), str) or not event[k].strip()
            for k in ("transaction_id", "event_id")
        )
        for event in events
    ):
        raise ValueError(
            "Outbox must contain event envelopes with stable non-empty IDs"
        )
    return events


def publish_events(
    events,
    topic,
    bootstrap_servers,
    *,
    timeout_seconds=15.0,
    delivery_timeout_ms=10000,
    queue_retry_limit=3,
    producer_factory=None,
):
    if (
        isinstance(timeout_seconds, bool)
        or not isinstance(timeout_seconds, (int, float))
        or not math.isfinite(timeout_seconds)
        or timeout_seconds <= 0
    ):
        raise ValueError("timeout_seconds must be finite and positive")
    if (
        not isinstance(delivery_timeout_ms, int)
        or isinstance(delivery_timeout_ms, bool)
        or delivery_timeout_ms <= 0
    ):
        raise ValueError("delivery_timeout_ms must be a positive integer")
    if (
        not isinstance(queue_retry_limit, int)
        or isinstance(queue_retry_limit, bool)
        or queue_retry_limit < 0
    ):
        raise ValueError("queue_retry_limit must be a nonnegative integer")
    # Validate/serialize the whole input before accepting any events into a queue.
    records = [
        (
            event["transaction_id"].encode("utf-8"),
            json.dumps(event, default=str).encode("utf-8"),
        )
        for event in events
    ]
    if not records:
        return
    if producer_factory is None:
        from confluent_kafka import Producer

        producer_factory = Producer
    try:
        producer = producer_factory(
            {
                "bootstrap.servers": bootstrap_servers,
                "client.id": "payment-simulator-producer",
                "enable.idempotence": True,
                "acks": "all",
                "message.timeout.ms": delivery_timeout_ms,
                "socket.timeout.ms": min(delivery_timeout_ms, 10000),
            }
        )
    except Exception:
        raise DeliveryError("Kafka producer initialization failed") from None
    delivered = failed = enqueued = 0
    enqueue_failed = False

    def callback(error, _message):
        nonlocal delivered, failed
        if error is None:
            delivered += 1
        else:
            failed += 1

    try:
        for key, value in records:
            for attempt in range(queue_retry_limit + 1):
                try:
                    producer.produce(
                        topic=topic, key=key, value=value, callback=callback
                    )
                    enqueued += 1
                    break
                except BufferError:
                    if attempt == queue_retry_limit:
                        raise
                    producer.poll(min(0.1, timeout_seconds))
            producer.poll(0)
    except Exception:
        enqueue_failed = True
    # Even enqueue failure may have an acknowledged prefix; drain that prefix but
    # never automatically resend it. Client delivery retry is bounded by timeout.
    try:
        remaining = producer.flush(timeout=timeout_seconds)
    except Exception:
        raise DeliveryError(
            f"Kafka flush failed: total={len(records)} enqueued={enqueued} delivered={delivered} failed={failed}"
        ) from None
    if (
        enqueue_failed
        or remaining != 0
        or failed
        or delivered != len(records)
        or enqueued != len(records)
    ):
        raise DeliveryError(
            f"Kafka publication incomplete: total={len(records)} enqueued={enqueued} delivered={delivered} failed={failed} pending={remaining}"
        )


def main():
    parser = argparse.ArgumentParser(
        description="Explicit one-attempt replay of retained event envelopes; ambiguous deliveries may duplicate"
    )
    parser.add_argument("--events", required=True)
    parser.add_argument("--topic", required=True)
    parser.add_argument("--bootstrap", default=os.getenv("KAFKA_BOOTSTRAP_SERVERS"))
    args = parser.parse_args()
    if not args.bootstrap:
        parser.error("--bootstrap or KAFKA_BOOTSTRAP_SERVERS is required")
    publish_events(read_outbox(args.events), args.topic, args.bootstrap)


if __name__ == "__main__":
    main()

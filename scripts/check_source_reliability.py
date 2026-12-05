"""Container-side real broker checks; runs only against an isolated probe broker."""

import argparse
import json
from pathlib import Path

from confluent_kafka import Consumer, TopicPartition
from confluent_kafka.admin import AdminClient, NewTopic

from digital_payments_lakehouse.bronze.ingest_payment_events import (
    get_spark_session,
    read_kafka_stream,
)
from simulator.delivery import DeliveryError, publish_events, read_outbox, write_outbox

BROKER = "kafka:29092"
TOPIC = "p14-source-probe"


def events(start, stop):
    return [
        {"event_id": f"event-{i}", "transaction_id": f"tx-{i}"}
        for i in range(start, stop)
    ]


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("mode", choices=["outage", "recovery", "loss"])
    args = parser.parse_args()
    report = {"mode": args.mode, "status": "IN_PROGRESS"}
    outbox = Path("/reports/events.json")
    if args.mode == "outage":
        write_outbox(events(0, 3), outbox)
        try:
            publish_events(
                read_outbox(outbox),
                TOPIC,
                BROKER,
                timeout_seconds=4,
                delivery_timeout_ms=1000,
            )
        except DeliveryError as exc:
            if "enqueued=3" not in str(exc) or "delivered=0" not in str(exc):
                raise RuntimeError(
                    "Outage probe failed before queue acknowledgement accounting"
                ) from None
            report.update(status="PASS", outage_failed_visibly=True, retained_events=3)
        else:
            raise RuntimeError("Broker outage was accepted as success")
    elif args.mode == "recovery":
        admin = AdminClient({"bootstrap.servers": BROKER})
        admin.create_topics([NewTopic(TOPIC, 1, 1)])[TOPIC].result(30)
        publish_events(read_outbox(outbox), TOPIC, BROKER)
        consumer = Consumer(
            {
                "bootstrap.servers": BROKER,
                "group.id": "p14-recovery",
                "enable.auto.commit": False,
            }
        )
        try:
            consumer.assign([TopicPartition(TOPIC, 0, 0)])
            messages = consumer.consume(3, timeout=20)
            if len(messages) != 3 or any(m.error() for m in messages):
                raise RuntimeError("Recovery replay consumption failed")
            if sorted(json.loads(m.value())["event_id"] for m in messages) != [
                f"event-{i}" for i in range(3)
            ]:
                raise RuntimeError("Recovered IDs differ from durable outbox")
        finally:
            consumer.close()
        report.update(status="PASS", recovered_events=3, stable_event_ids=True)
    else:
        admin = AdminClient({"bootstrap.servers": BROKER})
        spark = get_spark_session(app_name="p14-missing-offsets")
        checkpoint, sink = "/reports/checkpoint", "/reports/bronze"
        try:

            def stream():
                raw = read_kafka_stream(spark, BROKER, TOPIC)
                query = (
                    raw.writeStream.format("delta")
                    .option("checkpointLocation", checkpoint)
                    .trigger(availableNow=True)
                    .start(sink)
                )
                try:
                    if not query.awaitTermination(60):
                        raise RuntimeError("Probe stream timeout")
                finally:
                    if query.isActive:
                        query.stop()

            stream()
            if spark.read.format("delta").load(sink).count() != 3:
                raise RuntimeError("Initial Bronze probe did not consume three records")
            publish_events(events(3, 6), TOPIC, BROKER)
            # Deliberately expire only probe records needed by the saved checkpoint.
            futures = admin.delete_records([TopicPartition(TOPIC, 0, 6)])
            for future in futures.values():
                future.result(30)
            publish_events(events(6, 7), TOPIC, BROKER)
            try:
                stream()
            except Exception as exc:
                text = str(exc).lower()
                if not any(
                    x in text
                    for x in [
                        "data may have been lost",
                        "data loss",
                        "offset_out_of_range",
                        "offsetoutofrange",
                    ]
                ):
                    raise RuntimeError(
                        "Missing-offset probe failed for unexpected reason"
                    ) from None
            else:
                raise RuntimeError("Missing offsets were silently skipped")
            report.update(
                status="PASS",
                initial_bronze_rows=3,
                checkpoint_offset=3,
                deleted_before_offset=6,
                strict_missing_offsets_rejected=True,
            )
        finally:
            spark.stop()
    Path(f"/reports/{args.mode}.json").write_text(json.dumps(report, indent=2))
    print(json.dumps(report))


if __name__ == "__main__":
    main()

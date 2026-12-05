"""Real Spark/Delta tests for durable watermark, dedup, recovery and G0 routing."""

import json
from datetime import UTC, datetime, timedelta

import pytest
from delta import configure_spark_with_delta_pip
from pyspark.sql import SparkSession
from pyspark.sql import types as T

from digital_payments_lakehouse.silver import deduplicate_payment_events as job
from digital_payments_lakehouse.silver.contract import validate_payload
from digital_payments_lakehouse.silver.validate_payment_events import EVENT_SCHEMA
from simulator.payment_generator import PaymentSimulator

BASE = datetime(2026, 10, 23, 10, tzinfo=UTC)


@pytest.fixture(scope="module")
def spark():
    builder = (
        SparkSession.builder.master("local[2]")
        .appName("test-event-routing")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog",
        )
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.databricks.delta.snapshotPartitions", "2")
    )
    session = configure_spark_with_delta_pip(builder).getOrCreate()
    yield session
    session.stop()


def payload(event_id, event, ingestion, **changes):
    data = {
        "event_id": event_id,
        "transaction_id": f"tx-{event_id}",
        "event_type": "COMPLETED",
        "event_time": (BASE + timedelta(seconds=event)).isoformat(),
        "ingestion_time": (BASE + timedelta(seconds=ingestion)).isoformat(),
        "user_id": "usr-1",
        "merchant_id": "mer-1",
        "payment_channel": "BANK_A",
        "payment_method": "QR",
        "amount_minor": 100000,
        "currency": "VND",
        "producer_version": "v1.0",
    }
    return json.dumps(data | changes)


def frame(spark, payloads, offset_start=0):
    rows = []
    for i, raw in enumerate(payloads, offset_start):
        parsed = validate_payload(raw)
        assert not parsed["errors"], parsed["errors"]
        event = parsed["event"]
        rows.append(
            event
            | {
                "kafka_key": event["transaction_id"],
                "kafka_topic": "payment.events.raw",
                "kafka_partition": 0,
                "kafka_offset": i,
                "kafka_timestamp": BASE,
                "raw_payload": raw,
                "ingestion_date": "2026-10-23",
                "ingested_at_bronze": BASE,
                "event_date": event["event_time"].date(),
                "dq_app_id": "validation",
                "dq_batch_id": 0,
            }
        )
    lineage_types = [
        T.StringType(),
        T.StringType(),
        T.IntegerType(),
        T.LongType(),
        T.TimestampType(),
        T.StringType(),
        T.StringType(),
        T.TimestampType(),
    ]
    schema = T.StructType(
        [
            *[
                T.StructField(n, t, True)
                for n, t in zip(job.LINEAGE_COLUMNS, lineage_types, strict=True)
            ],
            *EVENT_SCHEMA.fields,
            T.StructField("event_date", T.DateType()),
            T.StructField("dq_app_id", T.StringType()),
            T.StructField("dq_batch_id", T.LongType()),
        ]
    )
    return spark.createDataFrame(rows, schema)


def read(spark, root, name):
    return spark.read.format("delta").load(f"{root}/{name}")


def ids(df):
    return {row.event_id for row in df.select("event_id").collect()}


def test_explicit_boundaries_and_late_reasons(spark):
    data = frame(
        spark,
        [
            payload("edge", 0, 120),
            payload("too-late", 0, 120.001),
            payload("behind", -1, 0),
            payload("in-window", 1, 2),
        ],
    )
    routed = job.route_events(job.fingerprint(data), BASE, 120)
    actual = {r.event_id: r.late_reason for r in routed.collect()}
    assert actual == {
        "edge": None,
        "too-late": "SOURCE_LATENESS",
        "behind": "BEHIND_WATERMARK",
        "in-window": None,
    }


def test_dedup_across_batches_watermark_idle_and_outage_backlog(spark, tmp_path):
    root = tmp_path.as_uri()
    first = frame(
        spark,
        [payload("a", 300, 301), payload("a", 300, 301.5), payload("b", 200, 201)],
    )
    job.process_batch(first, 0, target_root=root, app_id="route")
    second = frame(
        spark,
        [
            payload("old", 179, 180),
            payload("equal", 180, 181),
            payload("new", 400, 401),
            payload("a", 300, 302),
        ],
        3,
    )
    job.process_batch(second, 1, target_root=root, app_id="route")
    job.process_batch(second, 1, target_root=root, app_id="route")
    assert ids(read(spark, root, "payment_events_history")) == {
        "a",
        "b",
        "equal",
        "new",
    }
    assert read(spark, root, "payment_events_history").count() == 4
    assert ids(read(spark, root, "late_events_dlq")) == {"old"}
    with pytest.raises(ValueError, match="another app_id"):
        job.process_batch(second, 2, target_root=root, app_id="new-identity")
    with pytest.raises(ValueError, match="policy changed"):
        job.process_batch(
            second, 2, target_root=root, app_id="route", lateness_seconds=240
        )
    journal = read(spark, root, "event_routing_batches").orderBy("batch_id").collect()
    assert journal[1].watermark_before == (BASE + timedelta(seconds=180)).replace(
        tzinfo=None
    )
    # No input does not advance a watermark. Historical backlog is not late merely
    # because processing occurs long after its source ingestion timestamp.
    job.process_batch(frame(spark, []), 2, target_root=root, app_id="route")
    assert read(spark, root, "event_routing_batches").count() == 2
    job.process_batch(
        frame(spark, [payload("backlog", 410, 411)], 7),
        3,
        target_root=root,
        app_id="route",
    )
    assert "backlog" in ids(read(spark, root, "payment_events_history"))


def test_partial_failure_freezes_watermark_and_rejects_policy_drift(
    spark, tmp_path, monkeypatch
):
    root = tmp_path.as_uri()
    job.process_batch(
        frame(spark, [payload("seed", 500, 501)]), 0, target_root=root, app_id="failure"
    )
    second = frame(
        spark,
        [
            payload("late", 350, 600),
            payload("middle", 400, 401),
            payload("newest", 600, 601),
        ],
        1,
    )
    original = job.insert_missing

    def fail_history(df, path, keys, **kwargs):
        if path.endswith("payment_events_history"):
            raise OSError("injected history sink failure")
        return original(df, path, keys, **kwargs)

    monkeypatch.setattr(job, "insert_missing", fail_history)
    with pytest.raises(OSError, match="history sink"):
        job.process_batch(second, 1, target_root=root, app_id="failure")
    assert read(spark, root, "late_events_dlq").count() == 1
    with pytest.raises(ValueError, match="policy changed"):
        job.process_batch(
            second, 1, target_root=root, app_id="failure", lateness_seconds=60
        )
    with pytest.raises(ValueError, match="unfinished batch"):
        job.process_batch(second, 2, target_root=root, app_id="failure")
    with pytest.raises(ValueError, match="Finish the routing batch"):
        job.correct_late_events(spark, root)
    monkeypatch.setattr(job, "insert_missing", original)
    job.process_batch(second, 1, target_root=root, app_id="failure")
    assert ids(read(spark, root, "payment_events_history")) == {
        "seed",
        "middle",
        "newest",
    }
    assert read(spark, root, "late_events_dlq").count() == 1
    assert (
        read(spark, root, "event_routing_batches")
        .filter("state != 'COMPLETED'")
        .count()
        == 0
    )


def test_late_correction_retries_after_history_commit(spark, tmp_path, monkeypatch):
    root = tmp_path.as_uri()
    raw = [
        payload("normal", 300, 301),
        payload("late", 0, 200),
        payload("late", 0, 201),
    ]
    job.process_batch(frame(spark, raw), 0, target_root=root, app_id="correction")
    original = job.mark_corrected

    def fail_mark(*_):
        raise OSError("injected acknowledgement failure")

    monkeypatch.setattr(job, "mark_corrected", fail_mark)
    with pytest.raises(OSError, match="acknowledgement"):
        job.correct_late_events(spark, root)
    assert read(spark, root, "payment_events_history").count() == 2
    assert (
        read(spark, root, "late_events_dlq").filter("NOT correction_applied").count()
        == 2
    )
    monkeypatch.setattr(job, "mark_corrected", original)
    assert (
        job.correct_late_events(spark, root) == 2
    )  # acknowledged deliveries, not inserted events
    assert job.correct_late_events(spark, root) == 0
    history = read(spark, root, "payment_events_history")
    assert history.count() == 2
    assert history.filter("is_late_correction").first().event_id == "late"


def test_conflicting_ids_fail_without_overwriting_history(spark, tmp_path):
    root = tmp_path.as_uri()
    first = frame(spark, [payload("same-id", 1, 2)])
    job.process_batch(first, 0, target_root=root, app_id="conflict")
    changed = frame(spark, [payload("same-id", 1, 3, amount_minor=999)], 1)
    with pytest.raises(ValueError, match="immutable history"):
        job.process_batch(changed, 1, target_root=root, app_id="conflict")
    assert read(spark, root, "payment_events_history").first().amount_minor == 100000
    different_root = (tmp_path / "within-batch").as_uri()
    both = first.unionByName(changed)
    with pytest.raises(ValueError, match="one event_id in source"):
        job.process_batch(both, 0, target_root=different_root, app_id="within")


def test_deterministic_simulator_g0_routing_and_correction(spark, tmp_path):
    simulator = PaymentSimulator(seed=20260930)
    raw, truths = [], []
    for anomaly in ["NONE", "DUPLICATE", "OUT_OF_ORDER", "LATE_SHORT", "LATE_LONG"]:
        events, truth = simulator.generate_transaction(
            base_time=BASE, force_anomaly=anomaly
        )
        raw.extend(event.to_json() for event in events)
        truths.append(truth)
    root = tmp_path.as_uri()
    job.process_batch(frame(spark, raw), 0, target_root=root, app_id="g0")
    expected_late = {
        g.transaction_id for g in truths if g.expected_resolution == "ROUTED_TO_DLQ"
    }
    actual_late = {
        r.transaction_id for r in read(spark, root, "late_events_dlq").collect()
    }
    assert actual_late == expected_late  # precision=recall=1 for these forced scenarios
    all_event_ids = {json.loads(p)["event_id"] for p in raw}
    job.correct_late_events(spark, root)
    history = read(spark, root, "payment_events_history")
    assert ids(history) == all_event_ids
    assert history.count() == len(all_event_ids)


def test_streaming_checkpoint_restart_and_new_source_commit(spark, tmp_path):
    root = (tmp_path / "outputs").as_uri()
    source = (tmp_path / "staging").as_uri()
    checkpoint = (tmp_path / "checkpoint").as_uri()
    frame(spark, [payload("stream-1", 1, 2)]).write.format("delta").save(source)

    def run():
        query = (
            spark.readStream.format("delta")
            .load(source)
            .writeStream.foreachBatch(
                lambda df, bid: job.process_batch(
                    df, bid, target_root=root, app_id="stream"
                )
            )
            .option("checkpointLocation", checkpoint)
            .trigger(availableNow=True)
            .start()
        )
        assert query.awaitTermination(120)

    run()
    run()
    frame(
        spark, [payload("stream-1", 1, 3), payload("stream-2", 3, 4)], 1
    ).write.format("delta").mode("append").save(source)
    run()
    assert read(spark, root, "payment_events_history").count() == 2
    assert read(spark, root, "event_routing_batches").count() == 2

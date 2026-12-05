"""Spark/Delta integration: local filesystem fixtures, never production MinIO tables.

Run in the locked Spark container. Missing dependencies and initialization errors fail.
"""

import json
from datetime import UTC, datetime

import pytest
from delta import configure_spark_with_delta_pip
from pyspark.sql import SparkSession
from pyspark.sql import types as T

from digital_payments_lakehouse.silver import validate_payment_events as job


@pytest.fixture(scope="module")
def silver_spark():
    builder = (
        SparkSession.builder.master("local[2]")
        .appName("test-silver-validation")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog",
        )
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.databricks.delta.snapshotPartitions", "2")
    )
    spark = configure_spark_with_delta_pip(builder).getOrCreate()
    yield spark
    spark.stop()


def bronze_rows(spark, total, invalid):
    rows = []
    for offset in range(total):
        event = {
            "event_id": f"evt-{offset}",
            "transaction_id": f"tx-{offset}",
            "event_type": "COMPLETED",
            "event_time": "2026-10-24T00:30:00+07:00",
            "ingestion_time": "2026-10-24T00:30:01+07:00",
            "user_id": "usr-1",
            "merchant_id": "mer-1",
            "payment_channel": "BANK_A",
            "payment_method": "BANK_TRANSFER",
            "currency": "VND",
            "amount_minor": -1 if offset < invalid else 100000,
            "producer_version": "v1.0",
        }
        rows.append(
            (
                f"tx-{offset}",
                "payment.events.raw",
                0,
                offset,
                datetime(2026, 10, 23, tzinfo=UTC),
                json.dumps(event),
                "2026-10-23",
                datetime(2026, 10, 23, tzinfo=UTC),
            )
        )
    schema = T.StructType(
        [
            T.StructField(name, dtype, True)
            for name, dtype in zip(
                job.LINEAGE_COLUMNS,
                [
                    T.StringType(),
                    T.StringType(),
                    T.IntegerType(),
                    T.LongType(),
                    T.TimestampType(),
                    T.StringType(),
                    T.StringType(),
                    T.TimestampType(),
                ],
                strict=True,
            )
        ]
    )
    return spark.createDataFrame(rows, schema)


def count_table(spark, path):
    return spark.read.format("delta").load(str(path)).count()


def test_gate_pass_and_idempotent_retry(silver_spark, tmp_path):
    batch = bronze_rows(silver_spark, 100, 5)
    for _ in range(2):
        job.process_batch(batch, 0, target_root=tmp_path.as_uri(), app_id="pass")
    assert count_table(silver_spark, tmp_path / "quarantine_events") == 5
    assert count_table(silver_spark, tmp_path / "payment_events_validated") == 95
    valid = silver_spark.read.format("delta").load(
        str(tmp_path / "payment_events_validated")
    )
    assert isinstance(valid.schema["amount_minor"].dataType, T.LongType)
    assert str(valid.first().event_date) == "2026-10-23"
    bad = (
        silver_spark.read.format("delta")
        .load(str(tmp_path / "quarantine_events"))
        .first()
    )
    assert bad.kafka_offset == 0
    assert json.loads(bad.raw_payload)["amount_minor"] == -1
    assert bad.dq_errors


def test_breaker_preserves_quarantine_and_blocks_valid_rows(silver_spark, tmp_path):
    batch = bronze_rows(silver_spark, 50, 3)
    for _ in range(2):
        with pytest.raises(job.DataQualityCircuitBreaker):
            job.process_batch(batch, 0, target_root=tmp_path.as_uri(), app_id="blocked")
    assert count_table(silver_spark, tmp_path / "quarantine_events") == 3
    assert not (tmp_path / "payment_events_validated").exists()


def test_retry_after_partial_sink_failure(silver_spark, tmp_path, monkeypatch):
    batch = bronze_rows(silver_spark, 50, 2)
    original = job.append_idempotent

    def fail_valid(df, path, app_id, batch_id):
        if path.endswith("payment_events_validated"):
            raise OSError("injected second-sink outage")
        original(df, path, app_id, batch_id)

    monkeypatch.setattr(job, "append_idempotent", fail_valid)
    with pytest.raises(OSError, match="second-sink"):
        job.process_batch(batch, 0, target_root=tmp_path.as_uri(), app_id="partial")
    monkeypatch.setattr(job, "append_idempotent", original)
    job.process_batch(batch, 0, target_root=tmp_path.as_uri(), app_id="partial")
    assert count_table(silver_spark, tmp_path / "quarantine_events") == 2
    assert count_table(silver_spark, tmp_path / "payment_events_validated") == 48


def test_available_now_checkpoint_restart(silver_spark, tmp_path):
    source = tmp_path / "bronze"
    checkpoint = tmp_path / "checkpoint"
    target = tmp_path / "silver"
    bronze_rows(silver_spark, 50, 2).write.format("delta").save(source.as_uri())

    def run():
        query = (
            silver_spark.readStream.format("delta")
            .load(source.as_uri())
            .writeStream.foreachBatch(
                lambda df, bid: job.process_batch(
                    df, bid, target_root=target.as_uri(), app_id="stream-test"
                )
            )
            .option("checkpointLocation", checkpoint.as_uri())
            .trigger(availableNow=True)
            .start()
        )
        assert query.awaitTermination(120), "Stream failed to finish within 120 seconds"

    run()
    run()
    assert count_table(silver_spark, target / "payment_events_validated") == 48
    assert count_table(silver_spark, target / "quarantine_events") == 2


def test_empty_and_small_all_invalid_batch(silver_spark, tmp_path):
    job.process_batch(
        bronze_rows(silver_spark, 0, 0),
        0,
        target_root=tmp_path.as_uri(),
        app_id="small",
    )
    job.process_batch(
        bronze_rows(silver_spark, 49, 49),
        1,
        target_root=tmp_path.as_uri(),
        app_id="small",
    )
    assert count_table(silver_spark, tmp_path / "quarantine_events") == 49
    assert not (tmp_path / "payment_events_validated").exists()

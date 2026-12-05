"""Durable event-time routing, unique history and restart-safe late correction.

This is an application-level watermark journal, not Spark's native state store.
One writer (stream or correction) at a time is required per target root.
"""

from __future__ import annotations

import argparse
import logging
from datetime import timedelta
from functools import partial

from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from digital_payments_lakehouse.bronze.ingest_payment_events import (
    get_spark_session,
    load_config,
)
from digital_payments_lakehouse.silver.validate_payment_events import (
    EVENT_SCHEMA,
    LINEAGE_COLUMNS,
)

logger = logging.getLogger(__name__)
BASE_COLUMNS = [
    *LINEAGE_COLUMNS,
    *EVENT_SCHEMA.fieldNames(),
    "event_date",
    "dq_app_id",
    "dq_batch_id",
]
DELIVERY_KEY = ["kafka_topic", "kafka_partition", "kafka_offset"]
BUSINESS_COLUMNS = [
    name
    for name in EVENT_SCHEMA.fieldNames()
    if name not in {"ingestion_time", "producer_version"}
]
JOURNAL_SCHEMA = (
    "app_id string, batch_id long, state string, lateness_seconds int, "
    "input_count long, input_digest string, watermark_before timestamp, "
    "max_event_after timestamp"
)


def fingerprint(df: DataFrame) -> DataFrame:
    """An intentional retransmission may change ingestion time/producer version."""
    return df.select(*BASE_COLUMNS).withColumn(
        "_event_fingerprint", F.sha2(F.to_json(F.struct(*BUSINESS_COLUMNS)), 256)
    )


def unique_rows(df: DataFrame, keys: list[str]) -> DataFrame:
    """Deterministic representative; MERGE alone does not dedup its source."""
    order = ["ingestion_time", *DELIVERY_KEY, "dq_app_id", "dq_batch_id", "raw_payload"]
    window = Window.partitionBy(*keys).orderBy(
        *[F.col(c).asc_nulls_last() for c in order]
    )
    return (
        df.withColumn("_rn", F.row_number().over(window)).filter("_rn = 1").drop("_rn")
    )


def insert_missing(
    df: DataFrame, path: str, keys: list[str], *, partition_by: str | None = None
) -> None:
    """Insert-only Delta merge; caller supplies one source row per key."""
    if df.isEmpty():
        return
    spark = df.sparkSession
    if not DeltaTable.isDeltaTable(spark, path):
        writer = df.write.format("delta").mode("errorifexists")
        if partition_by:
            writer = writer.partitionBy(partition_by)
        writer.save(path)
        return
    condition = " AND ".join(f"t.{key} = s.{key}" for key in keys)
    (
        DeltaTable.forPath(spark, path)
        .alias("t")
        .merge(df.alias("s"), condition)
        .whenNotMatchedInsertAll()
        .execute()
    )


def assert_consistent_events(df: DataFrame, history_path: str) -> None:
    """Fail visibly on reused IDs with different business content; never overwrite."""
    conflicts = (
        df.groupBy("event_id")
        .agg(F.countDistinct("_event_fingerprint").alias("versions"))
        .filter("versions > 1")
    )
    if not conflicts.isEmpty():
        raise ValueError("Conflicting business payloads for one event_id in source")
    if DeltaTable.isDeltaTable(df.sparkSession, history_path):
        known = df.sparkSession.read.format("delta").load(history_path)
        conflicts = (
            df.alias("s")
            .join(known.alias("h"), "event_id")
            .filter(F.col("s._event_fingerprint") != F.col("h._event_fingerprint"))
        )
        if not conflicts.isEmpty():
            raise ValueError(
                "event_id conflicts with immutable history; input retained"
            )


def route_events(df: DataFrame, watermark, lateness_seconds: int) -> DataFrame:
    """No wall clock involved: outage/backlog duration is not event lateness."""
    lateness = F.col("ingestion_time").cast("double") - F.col("event_time").cast(
        "double"
    )
    behind = F.col("event_time") < F.lit(watermark).cast("timestamp")
    return (
        df.withColumn("source_lateness_seconds", lateness)
        .withColumn("routing_watermark", F.lit(watermark).cast("timestamp"))
        .withColumn(
            "late_reason",
            F.when(lateness > lateness_seconds, "SOURCE_LATENESS")
            .when(behind, "BEHIND_WATERMARK")
            .otherwise(F.lit(None).cast("string")),
        )
    )


def prepare_batch(
    df: DataFrame, batch_id: int, journal_path: str, app_id: str, lateness_seconds: int
):
    """Freeze routing policy before any data sink commits; reuse it on retry."""
    spark = df.sparkSession
    stats = df.agg(
        F.count("*").alias("total"),
        F.sum(F.xxhash64(*BASE_COLUMNS).cast("decimal(38,0)"))
        .cast("string")
        .alias("digest"),
    ).first()
    if stats.total == 0:
        return None
    previous_max = None
    if DeltaTable.isDeltaTable(spark, journal_path):
        journal = spark.read.format("delta").load(journal_path)
        if not journal.filter(F.col("app_id") != app_id).isEmpty():
            raise ValueError(
                "Target journal belongs to another app_id; use a separate replay root"
            )
        existing = journal.filter(F.col("batch_id") == batch_id).first()
        if existing:
            if (
                existing.lateness_seconds,
                existing.input_count,
                existing.input_digest,
            ) != (lateness_seconds, stats.total, stats.digest):
                raise ValueError(
                    "Retry input or lateness policy changed; refusing ambiguous replay"
                )
            return existing
        if not journal.filter("state != 'COMPLETED'").isEmpty():
            raise ValueError(
                "An unfinished batch must be retried before starting another batch"
            )
        last = journal.orderBy(F.col("batch_id").desc()).first()
        if last and last.lateness_seconds != lateness_seconds:
            raise ValueError("Lateness policy changed within a checkpoint lineage")
        if last and batch_id <= last.batch_id:
            raise ValueError("Batch IDs must advance monotonically")
        previous_max = last.max_event_after if last else None
    watermark = (
        previous_max - timedelta(seconds=lateness_seconds) if previous_max else None
    )
    routed = route_events(df, watermark, lateness_seconds)
    observed_max = (
        routed.filter("late_reason IS NULL").agg(F.max("event_time")).first()[0]
    )
    maximum = max(filter(None, [previous_max, observed_max]), default=None)
    row = (
        app_id,
        batch_id,
        "PREPARED",
        lateness_seconds,
        stats.total,
        stats.digest,
        watermark,
        maximum,
    )
    prepared = spark.createDataFrame([row], JOURNAL_SCHEMA)
    insert_missing(prepared, journal_path, ["app_id", "batch_id"])
    return prepared.first()


def process_batch(
    batch_df: DataFrame,
    batch_id: int,
    *,
    target_root: str,
    app_id: str,
    lateness_seconds: int = 120,
) -> None:
    if lateness_seconds <= 0 or not app_id.strip():
        raise ValueError("Positive lateness_seconds and a nonempty app_id are required")
    root = target_root.rstrip("/")
    history_path, journal_path = (
        f"{root}/payment_events_history",
        f"{root}/event_routing_batches",
    )
    events = fingerprint(batch_df).persist()
    routed = None
    try:
        batch = prepare_batch(events, batch_id, journal_path, app_id, lateness_seconds)
        if batch is None or batch.state == "COMPLETED":
            return
        assert_consistent_events(events, history_path)
        routed = route_events(
            events, batch.watermark_before, lateness_seconds
        ).persist()
        late = (
            routed.filter("late_reason IS NOT NULL")
            .withColumn("routing_app_id", F.lit(app_id))
            .withColumn("routing_batch_id", F.lit(batch_id).cast("long"))
            .withColumn("correction_applied", F.lit(False))
        )
        insert_missing(
            unique_rows(late, DELIVERY_KEY), f"{root}/late_events_dlq", DELIVERY_KEY
        )
        online = unique_rows(routed.filter("late_reason IS NULL"), ["event_id"])
        history = online.select(*BASE_COLUMNS, "_event_fingerprint").withColumn(
            "is_late_correction", F.lit(False)
        )
        insert_missing(history, history_path, ["event_id"], partition_by="event_date")
        # Last commit: only now may the next batch use max_event_after.
        DeltaTable.forPath(batch_df.sparkSession, journal_path).update(
            condition=(F.col("app_id") == app_id) & (F.col("batch_id") == batch_id),
            set={"state": F.lit("COMPLETED")},
        )
        late_count = late.count()
        logger.info(
            "ROUTING app=%s batch=%s input=%s late_deliveries=%s watermark=%s max_event=%s",
            app_id,
            batch_id,
            batch.input_count,
            late_count,
            batch.watermark_before,
            batch.max_event_after,
        )
    finally:
        if routed is not None:
            routed.unpersist()
        events.unpersist()


def mark_corrected(pending: DataFrame, dlq_path: str) -> None:
    keys = pending.select(*DELIVERY_KEY).dropDuplicates()
    condition = " AND ".join(f"t.{key} = s.{key}" for key in DELIVERY_KEY)
    (
        DeltaTable.forPath(pending.sparkSession, dlq_path)
        .alias("t")
        .merge(keys.alias("s"), condition)
        .whenMatchedUpdate(set={"correction_applied": F.lit(True)})
        .execute()
    )


def correct_late_events(spark: SparkSession, target_root: str) -> int:
    """Correct history, then acknowledge DLQ. Safe retry if acknowledgement fails."""
    root = target_root.rstrip("/")
    dlq_path, history_path = f"{root}/late_events_dlq", f"{root}/payment_events_history"
    if not DeltaTable.isDeltaTable(spark, dlq_path):
        return 0
    journal_path = f"{root}/event_routing_batches"
    if DeltaTable.isDeltaTable(spark, journal_path):
        journal = spark.read.format("delta").load(journal_path)
        if not journal.filter("state != 'COMPLETED'").isEmpty():
            raise ValueError("Finish the routing batch before correcting late events")
    pending = (
        spark.read.format("delta")
        .load(dlq_path)
        .filter("NOT correction_applied")
        .persist()
    )
    try:
        count = pending.count()
        if not count:
            return 0
        assert_consistent_events(pending, history_path)
        corrected = (
            unique_rows(pending, ["event_id"])
            .select(*BASE_COLUMNS, "_event_fingerprint")
            .withColumn("is_late_correction", F.lit(True))
        )
        insert_missing(corrected, history_path, ["event_id"], partition_by="event_date")
        mark_corrected(pending, dlq_path)
        logger.info("CORRECTION acknowledged_late_deliveries=%s", count)
        return count
    finally:
        pending.unpersist()


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", default="config/config.yaml")
    parser.add_argument("--source", default="s3a://silver/payment_events_validated")
    parser.add_argument("--target-root", default="s3a://silver")
    parser.add_argument(
        "--checkpoint", default="s3a://checkpoints/silver_payment_events_routing"
    )
    parser.add_argument("--app-id")
    parser.add_argument("--available-now", action="store_true")
    parser.add_argument("--processing-time", default="5 seconds")
    parser.add_argument("--correct-late", action="store_true")
    args = parser.parse_args()
    if not args.correct_late and (not args.app_id or not args.app_id.strip()):
        parser.error("--app-id is required for streaming")
    config = load_config(args.config)
    delay = config.get("streaming_slo", {}).get("watermark_lateness_seconds", 120)
    if not isinstance(delay, int) or isinstance(delay, bool) or delay <= 0:
        parser.error("watermark_lateness_seconds must be a positive integer")
    partitions = config.get("silver_processing", {}).get("shuffle_partitions", 4)
    if (
        not isinstance(partitions, int)
        or isinstance(partitions, bool)
        or partitions <= 0
    ):
        parser.error("silver_processing.shuffle_partitions must be a positive integer")
    spark = get_spark_session(app_name="silver-event-routing", config=config)
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    spark.conf.set("spark.sql.shuffle.partitions", str(partitions))
    try:
        if args.correct_late:
            correct_late_events(spark, args.target_root)
            return
        callback = partial(
            process_batch,
            target_root=args.target_root,
            app_id=args.app_id,
            lateness_seconds=delay,
        )
        writer = (
            spark.readStream.format("delta")
            .load(args.source)
            .writeStream.foreachBatch(callback)
            .option("checkpointLocation", args.checkpoint)
        )
        writer = (
            writer.trigger(availableNow=True)
            if args.available_now
            else writer.trigger(processingTime=args.processing_time)
        )
        writer.start().awaitTermination()
    finally:
        spark.stop()


if __name__ == "__main__":
    main()

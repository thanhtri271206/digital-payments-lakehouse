"""Checkpoint 3.1: Bronze Delta -> quarantine + typed validated staging."""

from __future__ import annotations

import argparse
import logging
from functools import partial

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql import types as T

from digital_payments_lakehouse.bronze.ingest_payment_events import (
    get_spark_session,
    load_config,
)
from digital_payments_lakehouse.silver.contract import (
    circuit_breaker_tripped,
    validate_payload,
)

logger = logging.getLogger(__name__)

EVENT_SCHEMA = T.StructType(
    [
        T.StructField(name, data_type, nullable)
        for name, data_type, nullable in [
            ("event_id", T.StringType(), False),
            ("transaction_id", T.StringType(), False),
            ("event_type", T.StringType(), False),
            ("event_time", T.TimestampType(), False),
            ("ingestion_time", T.TimestampType(), False),
            ("user_id", T.StringType(), False),
            ("merchant_id", T.StringType(), False),
            ("payment_channel", T.StringType(), False),
            ("payment_method", T.StringType(), False),
            ("amount_minor", T.LongType(), False),
            ("currency", T.StringType(), False),
            ("status_reason", T.StringType(), True),
            ("producer_version", T.StringType(), False),
        ]
    ]
)
VALIDATION_SCHEMA = T.StructType(
    [
        T.StructField("event", EVENT_SCHEMA, True),
        T.StructField("errors", T.ArrayType(T.StringType(), False), False),
    ]
)
LINEAGE_COLUMNS = [
    "kafka_key",
    "kafka_topic",
    "kafka_partition",
    "kafka_offset",
    "kafka_timestamp",
    "raw_payload",
    "ingestion_date",
    "ingested_at_bronze",
]


class DataQualityCircuitBreaker(RuntimeError):
    """Quarantine committed; valid downstream rows withheld pending remediation."""


def classify_bronze(df: DataFrame) -> DataFrame:
    """Reparse raw JSON rather than trusting permissive Bronze projections."""
    validate = F.udf(validate_payload, VALIDATION_SCHEMA)
    return df.select(*LINEAGE_COLUMNS).withColumn(
        "_validation", validate(F.col("raw_payload"))
    )


def append_idempotent(df: DataFrame, path: str, app_id: str, batch_id: int) -> None:
    """One Delta transaction per table; retry uses the same app/batch identity."""
    (
        df.write.format("delta")
        .mode("append")
        .option("txnAppId", app_id)
        .option("txnVersion", batch_id)
        .save(path)
    )


def process_batch(
    batch_df: DataFrame,
    batch_id: int,
    *,
    target_root: str,
    app_id: str,
    threshold: float = 0.05,
    min_batch_size: int = 50,
) -> None:
    """Classify once; commit diagnostics before deciding whether to publish valid rows."""
    # Validate settings even on an empty first batch, before any writes.
    circuit_breaker_tripped(0, 0, threshold, min_batch_size)
    classified = classify_bronze(batch_df).persist()
    try:
        is_invalid = F.size("_validation.errors") > 0
        stats = classified.agg(
            F.count("*").alias("total"),
            F.sum(F.when(is_invalid, 1).otherwise(0)).alias("invalid"),
        ).first()
        total, invalid = stats.total, stats.invalid or 0
        logger.info(
            "DQ app=%s batch=%s total=%s invalid=%s error_rate=%.6f",
            app_id,
            batch_id,
            total,
            invalid,
            invalid / total if total else 0,
        )
        if not total:
            return
        root = target_root.rstrip("/")
        if invalid:
            quarantine = classified.filter(is_invalid).select(
                *LINEAGE_COLUMNS,
                F.col("_validation.errors").alias("dq_errors"),
                F.lit(app_id).alias("dq_app_id"),
                F.lit(batch_id).cast("long").alias("dq_batch_id"),
            )
            append_idempotent(quarantine, f"{root}/quarantine_events", app_id, batch_id)
        if circuit_breaker_tripped(total, invalid, threshold, min_batch_size):
            raise DataQualityCircuitBreaker(
                f"Batch {batch_id}: {invalid}/{total} invalid; threshold={threshold}, "
                f"minimum={min_batch_size}. Quarantine saved; valid output withheld."
            )
        if total > invalid:
            valid = classified.filter(~is_invalid).select(
                *LINEAGE_COLUMNS,
                "_validation.event.*",
                F.to_date("_validation.event.event_time").alias("event_date"),
                F.lit(app_id).alias("dq_app_id"),
                F.lit(batch_id).cast("long").alias("dq_batch_id"),
            )
            append_idempotent(
                valid, f"{root}/payment_events_validated", app_id, batch_id
            )
    finally:
        classified.unpersist()


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", default="config/config.yaml")
    parser.add_argument("--source", default="s3a://bronze/payment_events")
    parser.add_argument("--target-root", default="s3a://silver")
    parser.add_argument(
        "--checkpoint", default="s3a://checkpoints/silver_payment_events_validation"
    )
    parser.add_argument(
        "--app-id",
        required=True,
        help="Stable identity paired with this checkpoint; new checkpoint => new ID",
    )
    parser.add_argument("--processing-time", default="5 seconds")
    parser.add_argument("--available-now", action="store_true")
    args = parser.parse_args()
    if not args.app_id.strip():
        parser.error("--app-id must not be empty")
    config = load_config(args.config)
    dq = config.get("data_quality", {})
    spark = get_spark_session(
        app_name="silver-payment-events-validation", config=config
    )
    # TimestampType and to_date must use UTC, regardless of the host's timezone.
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    try:
        callback = partial(
            process_batch,
            target_root=args.target_root,
            app_id=args.app_id,
            threshold=dq.get("circuit_breaker_error_rate", 0.05),
            min_batch_size=dq.get("circuit_breaker_min_batch_size", 50),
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

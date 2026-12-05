"""Write append-only BIGINT/UTC Delta fixtures for the Trino reader gate."""

import sys
from datetime import UTC, datetime

import boto3

from digital_payments_lakehouse.bronze.ingest_payment_events import get_spark_session
from digital_payments_lakehouse.runtime_config import resolve_connections


def main():
    settings = resolve_connections()
    s3 = boto3.client(
        "s3",
        endpoint_url=settings.minio_endpoint,
        aws_access_key_id=settings.minio_access_key,
        aws_secret_access_key=settings.minio_secret_key,
    )
    phase = sys.argv[1]
    if phase == "initial":
        s3.create_bucket(Bucket="p15-fixture")
    spark = get_spark_session(app_name="p15-delta-writer")
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    spark.conf.set("spark.sql.shuffle.partitions", "2")
    try:
        rows = (
            [(1, 2**63 - 1, datetime(2026, 12, 3, 0, 0, 0, tzinfo=UTC))]
            if phase == "initial"
            else [(2, 0, datetime(2026, 12, 3, 1, 0, 0, tzinfo=UTC))]
        )
        frame = spark.createDataFrame(
            rows, "id LONG, amount_minor LONG, event_time TIMESTAMP"
        )
        writer = frame.write.format("delta")
        if phase != "initial":
            writer = writer.mode("append")
        writer.save("s3a://p15-fixture/payments")
        print(f"PASS Spark Delta fixture {phase}")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()

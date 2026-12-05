"""Opt-in S3A/Delta check against a disposable object-store service.

Endpoint and credentials must be explicit. Never reads existing project buckets.
"""

import os
from uuid import uuid4

import boto3
import pytest

from digital_payments_lakehouse.bronze.ingest_payment_events import get_spark_session


@pytest.fixture
def object_store():
    client = boto3.client(
        "s3",
        endpoint_url=os.environ["MINIO_ENDPOINT"],
        aws_access_key_id=os.environ["MINIO_ACCESS_KEY"],
        aws_secret_access_key=os.environ["MINIO_SECRET_KEY"],
        region_name="us-east-1",
    )
    bucket = f"ci-p1-2-{uuid4().hex}"
    client.create_bucket(Bucket=bucket)
    try:
        yield bucket
    finally:
        # Only delete objects in this test's unique bucket, never shared source data.
        for page in client.get_paginator("list_objects_v2").paginate(Bucket=bucket):
            objects = [{"Key": item["Key"]} for item in page.get("Contents", [])]
            if objects:
                result = client.delete_objects(
                    Bucket=bucket, Delete={"Objects": objects}
                )
                assert not result.get("Errors"), result["Errors"]
        client.delete_bucket(Bucket=bucket)


def test_delta_round_trip_in_minio(object_store):
    spark = get_spark_session(app_name="pytest-external-minio")
    try:
        path = f"s3a://{object_store}/payments"
        spark.range(3).write.format("delta").save(path)
        actual = spark.read.format("delta").load(path)
        assert sorted(row.id for row in actual.collect()) == [0, 1, 2]
    finally:
        spark.stop()

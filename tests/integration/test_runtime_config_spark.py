"""Verify simulator/Spark connection agreement in a real JVM, without services."""

import logging

import pytest

from digital_payments_lakehouse.bronze.ingest_payment_events import get_spark_session
from digital_payments_lakehouse.runtime_config import ConfigurationError
from simulator.payment_generator import PaymentSimulator


def test_factory_uses_shared_precedence_in_hadoop_configuration(
    tmp_path, monkeypatch, caplog
):
    path = tmp_path / "config.yaml"
    path.write_text(
        "minio: {endpoint_url: 'http://file:9000', access_key: file-access, secret_key: file-secret}\n",
        encoding="utf-8",
    )
    monkeypatch.setenv("MINIO_ENDPOINT", "http://env:9000")
    monkeypatch.setenv("MINIO_ACCESS_KEY", "synthetic-access-sentinel")
    monkeypatch.setenv("MINIO_SECRET_KEY", "synthetic-secret-sentinel")
    simulator = PaymentSimulator(
        path, connection_overrides={"minio_endpoint": "http://explicit:9000"}
    )
    with caplog.at_level(logging.INFO):
        spark = get_spark_session(
            config=simulator.config, minio_endpoint="http://explicit:9000"
        )
    try:
        hadoop = spark.sparkContext._jsc.hadoopConfiguration()
        assert hadoop.get("fs.s3a.endpoint") == simulator.minio_endpoint
        assert hadoop.get("fs.s3a.access.key") == simulator.minio_access_key
        assert hadoop.get("fs.s3a.secret.key") == simulator.minio_secret_key
        assert "synthetic-access-sentinel" not in caplog.text
        assert "synthetic-secret-sentinel" not in caplog.text
        with pytest.raises(ConfigurationError, match="fresh process"):
            get_spark_session(minio_endpoint="http://different:9000")
        assert (
            spark.range(1).count() == 1
        )  # Factory must not stop another caller's context.
    finally:
        spark.stop()

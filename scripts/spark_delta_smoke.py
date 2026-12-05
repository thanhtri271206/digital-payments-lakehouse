"""Required local Spark/Delta smoke: failures propagate, no external services/data."""

import json
import sys
from datetime import UTC, datetime
from importlib.metadata import version
from pathlib import Path
from tempfile import TemporaryDirectory

from delta import configure_spark_with_delta_pip
from delta.tables import DeltaTable
from pyspark.sql import SparkSession
from pyspark.sql.types import LongType, StructField, StructType, TimestampType


def main() -> None:
    assert sys.version_info[:2] == (3, 12), sys.version
    assert version("pyspark") == "3.5.3"
    assert version("delta-spark") == "3.2.0"
    builder = (
        SparkSession.builder.master("local[2]")
        .appName("p1-1-spark-delta-smoke")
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
    try:
        java = spark.sparkContext._jvm.java.lang.System.getProperty("java.version")
        assert java.split(".")[0] == "17", java
        assert spark.version == "3.5.3", spark.version
        spark.sparkContext.setLogLevel("WARN")
        schema = StructType(
            [
                StructField("amount_minor", LongType(), False),
                StructField("event_time", TimestampType(), False),
            ]
        )
        when = datetime(2026, 12, 3, 0, 0, tzinfo=UTC)
        # Unique local namespace; never touches source data or existing checkpoints.
        with TemporaryDirectory(prefix="p1-1-delta-") as temporary:
            path = str(Path(temporary) / "payments")
            spark.createDataFrame([(2**63 - 1, when)], schema).write.format(
                "delta"
            ).save(path)
            spark.createDataFrame([(0, when)], schema).write.format("delta").mode(
                "append"
            ).save(path)
            current = spark.read.format("delta").load(path)
            assert current.schema["amount_minor"].dataType == LongType()
            assert sorted(row.amount_minor for row in current.collect()) == [
                0,
                2**63 - 1,
            ]
            assert {
                row[0]
                for row in current.selectExpr(
                    "date_format(event_time, 'yyyy-MM-dd HH:mm:ss')"
                ).collect()
            } == {"2026-12-03 00:00:00"}
            assert (
                spark.read.format("delta").option("versionAsOf", 0).load(path).count()
                == 1
            )
            assert {
                row.version
                for row in DeltaTable.forPath(spark, path).history().collect()
            } == {0, 1}
        print(
            json.dumps(
                {
                    "status": "PASS",
                    "python": sys.version.split()[0],
                    "java": java,
                    "spark": spark.version,
                    "delta": version("delta-spark"),
                    "checks": ["BIGINT", "UTC", "append", "versionAsOf", "history"],
                }
            )
        )
    finally:
        spark.stop()


if __name__ == "__main__":
    main()

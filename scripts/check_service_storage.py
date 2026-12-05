"""Run Spark Delta and streaming checkpoint probes as the scoped Spark identity."""

import os

from digital_payments_lakehouse.bronze.ingest_payment_events import get_spark_session


def main():
    root = os.environ["STORAGE_PROBE_PREFIX"]
    phase = os.environ["STORAGE_PROBE_PHASE"]
    spark = get_spark_session(app_name="p13-scoped-storage")
    spark.conf.set("spark.sql.shuffle.partitions", "2")
    spark.conf.set("spark.databricks.delta.snapshotPartitions", "2")
    source = f"s3a://bronze/{root}/input"
    sink = f"s3a://silver/{root}/output"
    checkpoint = f"s3a://checkpoints/{root}/stream"
    try:
        if phase == "before":
            spark.range(3).write.format("delta").save(source)
        elif phase == "after":
            spark.range(3, 5).write.format("delta").mode("append").save(source)
        else:
            raise ValueError("Unknown probe phase")

        def stream():
            query = (
                spark.readStream.format("delta")
                .load(source)
                .writeStream.format("delta")
                .option("checkpointLocation", checkpoint)
                .trigger(availableNow=True)
                .start(sink)
            )
            if not query.awaitTermination(120):
                raise RuntimeError("Storage probe timed out")

        stream()
        stream()  # same checkpoint retry must not duplicate the sink
        expected = [0, 1, 2] if phase == "before" else [0, 1, 2, 3, 4]
        if (
            sorted(row.id for row in spark.read.format("delta").load(sink).collect())
            != expected
        ):
            raise RuntimeError("Scoped stream/checkpoint content mismatch")
        print(
            f"PASS scoped Spark {phase}: {len(expected)} rows, checkpoint retry stable"
        )
    finally:
        spark.stop()


if __name__ == "__main__":
    main()

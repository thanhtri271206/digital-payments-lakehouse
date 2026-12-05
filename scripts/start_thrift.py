"""Start Spark SQL on the private writer interface, with secrets outside argv."""

import os
import socket
from pathlib import Path


def main():
    settings = {
        "spark.master": "local[2]",
        "spark.app.name": "p15-private-thrift",
        "spark.driver.memory": "2g",
        "spark.ui.enabled": "false",
        "spark.sql.shuffle.partitions": "2",
        "spark.sql.session.timeZone": "UTC",
        "spark.sql.extensions": "io.delta.sql.DeltaSparkSessionExtension",
        "spark.sql.catalog.spark_catalog": "org.apache.spark.sql.delta.catalog.DeltaCatalog",
        "spark.sql.catalogImplementation": "hive",
        "spark.hadoop.hive.metastore.uris": "thrift://hms:9083",
        "spark.sql.warehouse.dir": f"s3a://{os.environ['P15_BUCKET']}/warehouse",
        "spark.hadoop.fs.s3a.endpoint": "http://minio:9000",
        "spark.hadoop.fs.s3a.access.key": os.environ["MINIO_ACCESS_KEY"],
        "spark.hadoop.fs.s3a.secret.key": os.environ["MINIO_SECRET_KEY"],
        "spark.hadoop.fs.s3a.path.style.access": "true",
        "spark.hadoop.fs.s3a.connection.ssl.enabled": "false",
        "spark.hadoop.fs.s3a.aws.credentials.provider": "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider",
        "spark.hadoop.hive.server2.thrift.port": "10000",
        "spark.hadoop.hive.server2.thrift.bind.host": socket.gethostbyname(
            "writer-sql"
        ),
        "spark.hadoop.hive.server2.authentication": "NOSASL",
        "spark.hadoop.hive.server2.enable.doAs": "false",
    }
    config = Path("/tmp/thrift-defaults.conf")
    config.write_text(
        "\n".join(f"{key} {value}" for key, value in settings.items()) + "\n"
    )
    config.chmod(0o600)
    command = [
        os.environ["SPARK_HOME"] + "/bin/spark-submit",
        "--properties-file",
        str(config),
        "--class",
        "org.apache.spark.sql.hive.thriftserver.HiveThriftServer2",
        "spark-internal",
    ]
    os.execv(command[0], command)


if __name__ == "__main__":
    main()

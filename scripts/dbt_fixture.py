"""SQL input/check commands for the isolated Spark Thrift/dbt integration fixture."""

import json
import os
import sys
from importlib.metadata import version

from pyhive import hive


def main():
    mode = sys.argv[1]
    if mode == "versions":
        print(
            json.dumps(
                {
                    name: version(name)
                    for name in [
                        "dbt-core",
                        "dbt-spark",
                        "PyHive",
                        "thrift",
                        "pure-sasl",
                    ]
                }
            )
        )
        return
    connection = hive.Connection(
        host="writer-sql",
        port=10000,
        auth="NOSASL",
        username="dbt-writer",
        configuration={"spark.sql.session.timeZone": "UTC"},
    )
    schema, bucket = os.environ["P15_SCHEMA"], os.environ["P15_BUCKET"]
    try:
        cursor = connection.cursor()
        if mode == "initial":
            cursor.execute(
                f"CREATE DATABASE {schema} LOCATION 's3a://{bucket}/warehouse'"
            )
            cursor.execute(
                f"CREATE TABLE {schema}.input_events (id BIGINT, revision BIGINT, amount_minor BIGINT, event_time TIMESTAMP) USING DELTA LOCATION 's3a://{bucket}/input_events'"
            )
            cursor.execute(
                f"INSERT INTO {schema}.input_events VALUES (1, 1, 9223372036854775807, TIMESTAMP '2026-12-04 00:00:00'), (2, 1, 5, TIMESTAMP '2026-12-04 01:00:00')"
            )
        elif mode == "update":
            cursor.execute(
                f"INSERT INTO {schema}.input_events VALUES (2, 2, 0, TIMESTAMP '2026-12-04 02:00:00'), (3, 1, 100, TIMESTAMP '2026-12-04 03:00:00'), (3, 1, 100, TIMESTAMP '2026-12-04 03:00:00')"
            )
        elif mode == "snapshot":
            cursor.execute(
                f"SELECT id, revision, amount_minor, date_format(event_time, 'yyyy-MM-dd HH:mm:ss') FROM {schema}.payments ORDER BY id"
            )
            rows = cursor.fetchall()
            cursor.execute(f"DESCRIBE HISTORY {schema}.payments LIMIT 1")
            commit = cursor.fetchone()[0]
            cursor.execute(
                f"SELECT count(*), count(DISTINCT id) FROM {schema}.input_events"
            )
            source_rows, source_unique_ids = cursor.fetchone()
            print(
                json.dumps(
                    {
                        "rows": rows,
                        "delta_version": commit,
                        "source_rows": source_rows,
                        "source_unique_ids": source_unique_ids,
                    }
                )
            )
            return
        else:
            raise ValueError("Unknown fixture mode")
        print(json.dumps({"mode": mode, "status": "PASS"}))
    finally:
        connection.close()


if __name__ == "__main__":
    main()

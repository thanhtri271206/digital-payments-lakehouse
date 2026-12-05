"""Isolated P1.5 catalog reader gate: Spark Delta -> HMS/Postgres -> Trino.

Administrative fixture only, not authenticated consumer/BI governance. Credentials
and JDBC configuration stay under ignored data/compatibility. All services stop
on exit; named fixture volumes remain for diagnosis/reproduction.
"""

import argparse
import hashlib
import json
import os
import re
import secrets
import subprocess
import time
import urllib.error
import urllib.request
from pathlib import Path
from xml.etree.ElementTree import Element, SubElement, tostring


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    root = Path(__file__).resolve().parents[1]
    output = args.output.resolve()
    if not output.is_relative_to(root / "data/compatibility"):
        raise ValueError("Use private data/compatibility output")
    output.mkdir(parents=True, exist_ok=False)
    project = "dp-catalog-" + secrets.token_hex(4)
    report = {"status": "IN_PROGRESS", "project": project, "stage": "prepare"}
    secret_values = []

    def run(*argv, env=None, timeout=240):
        result = subprocess.run(
            ["docker", *argv], env=env, capture_output=True, text=True, timeout=timeout
        )
        if result.returncode:
            text = result.stdout + result.stderr
            for value in secret_values:
                text = text.replace(value, "[REDACTED]")
            (output / "failure.log").write_text(text, encoding="utf-8")
            raise RuntimeError(
                f"Catalog command failed at {report['stage']}; see private diagnostics"
            )
        return result.stdout.strip()

    candidates = json.loads((root / "docker/catalog/candidates.json").read_text())
    for relative, expected_hash in candidates["source_sha256"].items():
        if hashlib.sha256((root / relative).read_bytes()).hexdigest() != expected_hash:
            raise RuntimeError(
                "Fixture source differs from candidate matrix; revalidate explicitly"
            )
    refs = {name: image["digest"] for name, image in candidates["images"].items()}
    refs["HMS"] = candidates["images"]["HMS"][
        "candidate_ref"
    ]  # local build, not a published registry image
    env = os.environ.copy()
    report["images"] = {}
    for name, ref in refs.items():
        inspected = json.loads(run("image", "inspect", ref))[0]
        if inspected["Id"] != candidates["images"][name]["id"]:
            raise RuntimeError(
                "Candidate image differs from accepted matrix; revalidate explicitly"
            )
        digest = (
            inspected["RepoDigests"][0]
            if inspected.get("RepoDigests")
            else inspected["Id"]
        )
        env[f"P15_{name}_IMAGE"] = digest
        report["images"][name] = {
            "candidate_ref": ref,
            "digest": digest,
            "id": inspected["Id"],
            "size_bytes": inspected["Size"],
        }
    for name in ["POSTGRES_PASSWORD", "HMS_PASSWORD", "STORAGE_PASSWORD"]:
        env[f"P15_{name}"] = secrets.token_hex(24)
        secret_values.append(env[f"P15_{name}"])
    env["P15_STORAGE_USER"] = "fixture-" + secrets.token_hex(4)
    secret_values.append(env["P15_STORAGE_USER"])
    env["P15_PRIVATE_DIR"] = output.as_posix()
    (output / "fixture.env").write_text(
        "\n".join(f"{k}={v}" for k, v in env.items() if k.startswith("P15_")),
        encoding="utf-8",
    )
    (output / "postgres-init.sql").write_text(
        f"CREATE ROLE hms LOGIN PASSWORD '{env['P15_HMS_PASSWORD']}' NOSUPERUSER;\nCREATE DATABASE hms OWNER hms;\n"
    )
    config = Element("configuration")
    for name, value in {
        "javax.jdo.option.ConnectionURL": "jdbc:postgresql://postgres:5432/hms",
        "javax.jdo.option.ConnectionDriverName": "org.postgresql.Driver",
        "javax.jdo.option.ConnectionUserName": "hms",
        "javax.jdo.option.ConnectionPassword": env["P15_HMS_PASSWORD"],
        "hive.metastore.warehouse.dir": "file:/tmp/fixture-warehouse",
        "hive.metastore.schema.verification": "true",
        "datanucleus.schema.autoCreateAll": "false",
        "fs.s3.impl": "org.apache.hadoop.fs.s3a.S3AFileSystem",
        "fs.s3a.impl": "org.apache.hadoop.fs.s3a.S3AFileSystem",
        "fs.s3a.endpoint": "http://minio:9000",
        "fs.s3a.path.style.access": "true",
        "fs.s3a.connection.ssl.enabled": "false",
        "fs.s3a.access.key": env["P15_STORAGE_USER"],
        "fs.s3a.secret.key": env["P15_STORAGE_PASSWORD"],
        "fs.s3a.aws.credentials.provider": "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider",
    }.items():
        prop = SubElement(config, "property")
        SubElement(prop, "name").text = name
        SubElement(prop, "value").text = value
    (output / "hive-site.xml").write_bytes(tostring(config))
    trino = output / "trino"
    (trino / "catalog").mkdir(parents=True)
    template = project + "-template"
    run("create", "--name", template, env["P15_TRINO_IMAGE"])
    try:
        run("cp", template + ":/etc/trino/jvm.config", str(trino / "jvm.config"))
    finally:
        run("rm", "-v", template)
    jvm = (trino / "jvm.config").read_text()
    jvm = re.sub(r"(?m)^-Xmx.*$", "-Xmx2G", jvm)
    if "-Xmx2G" not in jvm:
        jvm += "\n-Xmx2G\n"
    (trino / "jvm.config").write_text(jvm)
    (trino / "node.properties").write_text(
        f"node.environment=compatibility\nnode.id={project}\nnode.data-dir=/tmp/trino-data\n"
    )
    (trino / "config.properties").write_text(
        "coordinator=true\nnode-scheduler.include-coordinator=true\nhttp-server.http.port=8080\ndiscovery.uri=http://localhost:8080\nquery.max-memory=512MB\nquery.max-memory-per-node=256MB\nmemory.heap-headroom-per-node=256MB\n"
    )
    (trino / "log.properties").write_text("io.trino=INFO\n")
    (trino / "catalog/lake.properties").write_text(
        "connector.name=delta_lake\nhive.metastore.uri=thrift://hms:9083\nfs.s3.enabled=true\n"
        "s3.endpoint=http://minio:9000\ns3.region=us-east-1\ns3.path-style-access=true\n"
        f"s3.aws-access-key={env['P15_STORAGE_USER']}\ns3.aws-secret-key={env['P15_STORAGE_PASSWORD']}\n"
        "delta.register-table-procedure.enabled=true\n"
    )
    # The image's shell healthcheck does not trim CR from Windows properties.
    for path in trino.rglob("*"):
        if path.is_file():
            path.write_bytes(path.read_bytes().replace(b"\r\n", b"\n"))
    base = ["compose", "-f", str(root / "docker/compose.catalog.yml"), "-p", project]

    def dc(*argv, timeout=240):
        return run(*base, *argv, env=env, timeout=timeout)

    def sql(text):
        port = dc("port", "trino", "8080").rsplit(":", 1)[1]
        url = f"http://127.0.0.1:{port}/v1/statement"
        request = urllib.request.Request(
            url,
            data=text.encode(),
            headers={"X-Trino-User": "fixture-admin", "X-Trino-Time-Zone": "UTC"},
        )
        rows = []
        for _ in range(120):
            with urllib.request.urlopen(request, timeout=10) as response:
                result = json.load(response)
            if "error" in result:
                if result["error"].get("errorName") == "SERVER_STARTING_UP":
                    raise OSError("Trino is starting")
                (output / "query-error.json").write_text(
                    json.dumps(result["error"], indent=2)
                )
                raise RuntimeError(
                    f"Trino query failed at {report['stage']}; inspect private query-error.json"
                )
            rows.extend(result.get("data", []))
            if not result.get("nextUri"):
                return rows
            # nextUri advertises internal hostname: rewrite only to the known local endpoint.
            from urllib.parse import urlsplit

            request = urllib.request.Request(
                f"http://127.0.0.1:{port}" + urlsplit(result["nextUri"]).path,
                headers={"X-Trino-User": "fixture-admin", "X-Trino-Time-Zone": "UTC"},
            )
            time.sleep(0.1)
        raise RuntimeError("Trino query timed out")

    report_file = output / "result.json"
    try:
        report["stage"] = "startup"
        report_file.write_text(json.dumps(report, indent=2))
        dc("up", "-d", "--pull", "never", "postgres", "hms", "minio", "trino")
        for _ in range(60):
            try:
                if sql("SELECT 1") == [[1]]:
                    break
            except (urllib.error.URLError, TimeoutError, OSError):
                time.sleep(2)
        else:
            raise RuntimeError("Trino did not start")
        report["trino_version"] = sql("SELECT version()")[0][0]
        report["stage"] = "spark-initial"
        print("Catalog services running; writing Delta fixture", flush=True)
        dc("run", "--rm", "--no-deps", "-T", "spark", "initial")
        report["stage"] = "hms-register"
        sql("CREATE SCHEMA lake.compat")
        sql(
            "CALL lake.system.register_table(schema_name => 'compat', table_name => 'payments', table_location => 's3://p15-fixture/payments')"
        )
        query = "SELECT id, amount_minor, format_datetime(event_time, 'yyyy-MM-dd HH:mm:ss'), typeof(amount_minor) FROM lake.compat.payments ORDER BY id"
        expected = [[1, 2**63 - 1, "2026-12-03 00:00:00", "bigint"]]
        if sql(query) != expected:
            raise RuntimeError("Initial BIGINT/UTC reader mismatch")
        report["stage"] = "spark-append"
        dc("run", "--rm", "--no-deps", "-T", "spark", "append")
        expected.append([2, 0, "2026-12-03 01:00:00", "bigint"])
        if sql(query) != expected:
            raise RuntimeError("Trino did not observe appended commit correctly")
        report["postgres_version"] = dc(
            "exec",
            "-T",
            "postgres",
            "psql",
            "-U",
            "bootstrap",
            "-Atc",
            "SHOW server_version",
        )
        report["hms_table_rows"] = dc(
            "exec",
            "-T",
            "postgres",
            "psql",
            "-U",
            "bootstrap",
            "-d",
            "hms",
            "-Atc",
            'SELECT count(*) FROM "TBLS"',
        )
        ids = dc("ps", "-q").splitlines()
        for _ in range(20):
            trino_id = dc("ps", "-q", "trino")
            state = json.loads(run("inspect", trino_id))[0]["State"]
            if state.get("Health", {}).get("Status") == "healthy":
                break
            time.sleep(1)
        else:
            raise RuntimeError("Trino healthcheck did not pass")
        report["trino_healthy"] = True
        report["resource_sample"] = run(
            "stats", "--no-stream", "--format", "{{json .}}", *ids
        ).splitlines()
        report.update(
            status="PASS",
            stage="accepted",
            observed_rows=expected,
            appended_commit_visible=True,
            bigint_exact=True,
            utc_exact=True,
        )
        print("PASS Spark -> Delta -> HMS/PostgreSQL -> Trino after append", flush=True)
    except Exception as exc:
        report.update(status="FAIL", failure_type=type(exc).__name__)
        raise
    finally:
        try:
            dc("stop", "--timeout", "30")
            report["services_stopped"] = True
        finally:
            report_file.write_text(json.dumps(report, indent=2))


if __name__ == "__main__":
    main()

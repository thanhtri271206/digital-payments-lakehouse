"""P1.5c: incremental dbt -> private Spark Thrift -> Delta/HMS -> Trino.

Reuse the accepted catalog services, adding only a writer and one-off dbt tools.
All mutations are in a unique synthetic bucket/schema, never deployment data.
"""

import argparse
import hashlib
import json
import os
import secrets
import subprocess
import time
import urllib.error
import urllib.request
from datetime import UTC, datetime
from pathlib import Path
from urllib.parse import urlsplit


def validate_dbt_results(payload):
    results = payload["results"]
    identities = [item["unique_id"] for item in results]
    if (
        len(results) != 6
        or len(set(identities)) != 6
        or sum(name.startswith("model.") for name in identities) != 1
        or sum(name.startswith("test.") for name in identities) != 5
        or any(
            item["status"]
            != ("success" if item["unique_id"].startswith("model.") else "pass")
            for item in results
        )
    ):
        raise AssertionError("Expected one successful model and five passing tests")
    return [
        {"unique_id": item["unique_id"], "status": item["status"]} for item in results
    ]


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--catalog", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    root = Path(__file__).resolve().parents[1]
    catalog, output = args.catalog.resolve(), args.output.resolve()
    private = root / "data/compatibility"
    if not catalog.is_relative_to(private) or not output.is_relative_to(private):
        raise ValueError("Use private data/compatibility paths")
    accepted = json.loads((catalog / "result.json").read_text())
    source_project = accepted["project"]
    if (
        accepted["status"] != "PASS"
        or not accepted.get("services_stopped")
        or not source_project.startswith("dp-catalog-")
    ):
        raise ValueError("An accepted, stopped catalog fixture is required")
    output.mkdir(parents=True, exist_ok=False)
    (output / "results").mkdir()
    suffix = secrets.token_hex(4)
    project = "dp-dbt-" + suffix
    env = os.environ.copy()
    for line in (catalog / "fixture.env").read_text().splitlines():
        key, value = line.split("=", 1)
        if not key.startswith("P15_"):
            raise ValueError("Unexpected fixture variable")
        env[key] = value
    env.update(
        P15_SCHEMA="p15_dbt_" + suffix,
        P15_BUCKET="p15-dbt-" + suffix,
        P15_WRITER_DIR=output.as_posix(),
        P15_BACKEND_NETWORK=source_project + "_data",
    )
    private_values = [
        value
        for key, value in env.items()
        if key.startswith("P15_") and ("PASSWORD" in key or key.endswith("_USER"))
    ]
    report = {
        "status": "IN_PROGRESS",
        "stage": "prepare",
        "project": project,
        "catalog_project": source_project,
        "schema": env["P15_SCHEMA"],
        "bucket": env["P15_BUCKET"],
        "started_at": datetime.now(UTC).isoformat(),
        "checks": [],
        "dbt_runs": {},
    }
    source_base = [
        "compose",
        "-f",
        str(root / "docker/compose.catalog.yml"),
        "-p",
        source_project,
    ]
    writer_base = ["compose", "-f", str(root / "docker/compose.dbt.yml"), "-p", project]

    def run(*argv, expected_failure=False, timeout=240):
        result = subprocess.run(
            ["docker", *argv], env=env, capture_output=True, text=True, timeout=timeout
        )
        text = result.stdout + result.stderr
        for value in private_values:
            text = text.replace(value, "[REDACTED]")
        if result.returncode or expected_failure:
            (output / (report["stage"] + ".log")).write_text(text, encoding="utf-8")
        if expected_failure:
            if result.returncode == 0:
                raise AssertionError("Expected command failure did not occur")
            return result.returncode
        if result.returncode:
            raise RuntimeError(
                f"Docker command failed at {report['stage']}; inspect private diagnostics"
            )
        return result.stdout.strip()

    def source(*argv):
        return run(*source_base, *argv)

    def writer(*argv, **kwargs):
        return run(*writer_base, *argv, **kwargs)

    def check(name, observed, expected=True):
        report["checks"].append(
            {
                "name": name,
                "pass": observed == expected,
                "observed": observed,
                "expected": expected,
            }
        )
        if observed != expected:
            raise AssertionError(name)

    if run(
        "ps", "-q", "--filter", f"label=com.docker.compose.project={source_project}"
    ):
        raise RuntimeError("Source project is running; refusing concurrent fixture use")
    matrix = json.loads((root / "docker/catalog/candidates.json").read_text())
    for name in ["TRINO", "POSTGRES", "HMS", "MINIO"]:
        if (
            run("image", "inspect", env[f"P15_{name}_IMAGE"], "--format", "{{.Id}}")
            != matrix["images"][name]["id"]
        ):
            raise ValueError("Candidate image ID changed")
    env["P15_SPARK_IMAGE"] = run(
        "image", "inspect", "digital-payments-spark:p1.1", "--format", "{{.Id}}"
    )
    if (
        env["P15_SPARK_IMAGE"]
        != "sha256:0fa93b3ec99212ad6f0b68a22ef57e0f309e6eae9c268a39bee79624d2382526"
    ):
        raise ValueError("Accepted Spark image ID changed")
    env["P15_DBT_IMAGE"] = run(
        "image", "inspect", "digital-payments-dbt:p1.5", "--format", "{{.Id}}"
    )
    writer_candidate = json.loads((root / "docker/dbt/candidate.json").read_text())
    if env["P15_DBT_IMAGE"] != writer_candidate["image_id"]:
        raise ValueError("dbt image differs from accepted candidate")
    for file, digest in writer_candidate["build_source_sha256"].items():
        if hashlib.sha256((root / file).read_bytes()).hexdigest() != digest:
            raise ValueError(
                "dbt build source changed; rebuild and revalidate explicitly"
            )
    report["images"] = {
        name: env[name]
        for name in ["P15_SPARK_IMAGE", "P15_DBT_IMAGE", "P15_TRINO_IMAGE"]
    }
    files = [
        "scripts/accept_dbt_writer.py",
        "scripts/start_thrift.py",
        "scripts/dbt_fixture.py",
        "docker/compose.dbt.yml",
        "docker/dbt/Dockerfile",
        "tools/dbt/pyproject.toml",
        "tools/dbt/uv.lock",
        "docker/dbt/candidate.json",
        *[
            p.relative_to(root).as_posix()
            for p in sorted((root / "dbt").rglob("*"))
            if p.is_file()
        ],
    ]
    report["source_sha256"] = {
        file: hashlib.sha256((root / file).read_bytes()).hexdigest() for file in files
    }
    (output / "fixture.env").write_text(
        "\n".join(f"{k}={v}" for k, v in env.items() if k.startswith("P15_"))
    )

    def fixture(mode):
        return json.loads(writer("run", "--rm", "--no-deps", "-T", "dbt", mode))

    def build(stage):
        report["stage"] = stage
        writer(
            "run",
            "--rm",
            "--no-deps",
            "-T",
            "--entrypoint",
            "dbt",
            "dbt",
            "--no-use-colors",
            "--no-partial-parse",
            "--log-path",
            f"/results/{stage}/logs",
            "build",
            "--target-path",
            f"/results/{stage}",
        )
        payload = json.loads((output / f"results/{stage}/run_results.json").read_text())
        report["dbt_runs"][stage] = validate_dbt_results(payload)
        manifest = json.loads((output / f"results/{stage}/manifest.json").read_text())
        model_config = manifest["nodes"]["model.payments_compatibility.payments"][
            "config"
        ]
        check(
            stage + "_model_configuration",
            {
                key: model_config[key]
                for key in [
                    "materialized",
                    "incremental_strategy",
                    "unique_key",
                    "file_format",
                ]
            },
            {
                "materialized": "incremental",
                "incremental_strategy": "merge",
                "unique_key": "id",
                "file_format": "delta",
            },
        )
        compiled = (
            output / f"results/{stage}/run/payments_compatibility/models/payments.sql"
        ).read_text()
        check(
            stage + "_compiled_merge",
            "merge into" in compiled.lower(),
            stage != "initial-build",
        )

    def wait_thrift():
        for _ in range(80):
            container = writer("ps", "-q", "thrift")
            state = json.loads(run("inspect", container))[0]["State"]
            if not state["Running"]:
                raise RuntimeError("Thrift exited during startup")
            if state.get("Health", {}).get("Status") == "healthy":
                return
            time.sleep(2)
        raise TimeoutError("Thrift not healthy")

    def sql(text):
        endpoint = (
            "http://127.0.0.1:" + source("port", "trino", "8080").rsplit(":", 1)[1]
        )
        headers = {"X-Trino-User": "fixture-admin", "X-Trino-Time-Zone": "UTC"}
        request = urllib.request.Request(
            endpoint + "/v1/statement", data=text.encode(), headers=headers
        )
        rows, deadline = [], time.monotonic() + 30
        while time.monotonic() < deadline:
            with urllib.request.urlopen(request, timeout=10) as response:
                result = json.load(response)
            if "error" in result:
                if result["error"]["errorName"] == "SERVER_STARTING_UP":
                    raise OSError("Trino starting")
                raise RuntimeError("Trino query error: " + result["error"]["errorName"])
            rows.extend(result.get("data", []))
            if not result.get("nextUri"):
                return rows
            next_url = urlsplit(result["nextUri"])
            request = urllib.request.Request(
                endpoint
                + next_url.path
                + ("?" + next_url.query if next_url.query else ""),
                headers=headers,
            )
            time.sleep(0.1)
        raise TimeoutError("Trino query exceeded 30s")

    def readback(expected):
        query = f"SELECT id, revision, amount_minor, format_datetime(event_time, 'yyyy-MM-dd HH:mm:ss') FROM lake.{env['P15_SCHEMA']}.payments ORDER BY id"
        check(report["stage"] + "_trino_exact", sql(query), expected)
        snapshot = fixture("snapshot")
        check(report["stage"] + "_spark_exact", snapshot["rows"], expected)
        check(
            report["stage"] + "_source_shape",
            [snapshot["source_rows"], snapshot["source_unique_ids"]],
            [2 if len(expected) == 2 else 5, len(expected)],
        )
        report.setdefault("snapshots", {})[report["stage"]] = snapshot
        return snapshot

    try:
        report["stage"] = "startup"
        source("up", "-d", "--pull", "never", "postgres", "hms", "minio", "trino")
        source(
            "exec",
            "-T",
            "-e",
            "P15_BUCKET=" + env["P15_BUCKET"],
            "minio",
            "/bin/sh",
            "-c",
            'mc alias set writer http://localhost:9000 "$MINIO_ROOT_USER" "$MINIO_ROOT_PASSWORD" >/dev/null && mc mb writer/"$P15_BUCKET" >/dev/null',
        )
        writer("up", "-d", "--pull", "never", "thrift")
        wait_thrift()
        for _ in range(60):
            try:
                if sql("SELECT 1") == [[1]]:
                    break
            except (OSError, urllib.error.URLError):
                time.sleep(2)
        else:
            raise RuntimeError("Trino not ready")
        report["versions"] = fixture("versions")
        check("dbt_runtime_versions", report["versions"], writer_candidate["versions"])
        check("trino_version", sql("SELECT version()"), [["484"]])
        # A probe shares the real Trino consumer's complete network namespace.
        reader = source("ps", "-q", "trino")
        writer_inspect = json.loads(run("inspect", writer("ps", "-q", "thrift")))[0]
        check(
            "writer_has_no_host_ports",
            not writer_inspect["NetworkSettings"]["Ports"].get("10000/tcp"),
        )
        addresses = [
            network["IPAddress"]
            for network in writer_inspect["NetworkSettings"]["Networks"].values()
        ]
        probe = (
            "import json,socket\nresults=[]\nfor ip in "
            + repr(addresses)
            + ":\n try:\n  socket.create_connection((ip,10000),timeout=2).close(); results.append(True)\n except OSError:\n  results.append(False)\nprint(json.dumps(results))"
        )
        observed = json.loads(
            run(
                "run",
                "--rm",
                "--pull",
                "never",
                "--network",
                "container:" + reader,
                "--entrypoint",
                "python",
                env["P15_DBT_IMAGE"],
                "-c",
                probe,
            )
        )
        check(
            "consumer_cannot_connect_writer_interfaces",
            observed,
            [False] * len(addresses),
        )
        report["stage"] = "input-initial"
        fixture("initial")
        initial = [
            [1, 1, 2**63 - 1, "2026-12-04 00:00:00"],
            [2, 1, 5, "2026-12-04 01:00:00"],
        ]
        build("initial-build")
        readback(initial)
        build("same-input-rerun")
        readback(initial)
        report["stage"] = "input-update-replay"
        fixture("update")
        updated = [
            initial[0],
            [2, 2, 0, "2026-12-04 02:00:00"],
            [3, 1, 100, "2026-12-04 03:00:00"],
        ]
        build("update-build")
        before_failure = readback(updated)
        report["stage"] = "invalid-sql"
        code = writer(
            "run",
            "--rm",
            "--no-deps",
            "-T",
            "--entrypoint",
            "dbt",
            "dbt",
            "--no-use-colors",
            "--log-path",
            "/results/invalid-sql/logs",
            "run",
            "--target-path",
            "/results/invalid-sql",
            "--vars",
            '{"inject_sql_failure": true}',
            expected_failure=True,
        )
        payload = json.loads(
            (output / "results/invalid-sql/run_results.json").read_text()
        )
        check(
            "invalid_sql_model_error",
            [item["status"] for item in payload["results"]],
            ["error"],
        )
        report["invalid_sql_exit"] = code
        failure = payload["results"][0]["message"]
        check(
            "invalid_sql_expected_cause",
            "UNRESOLVED_COLUMN" in failure
            and "missing_failure_probe_column" in failure,
        )
        check("invalid_sql_preserved_commit", fixture("snapshot"), before_failure)
        report["stage"] = "writer-outage"
        writer("stop", "--timeout", "30", "thrift")
        report["outage_exit"] = writer(
            "run",
            "--rm",
            "--no-deps",
            "-T",
            "--entrypoint",
            "dbt",
            "dbt",
            "--no-use-colors",
            "--log-path",
            "/results/writer-outage/logs",
            "run",
            "--target-path",
            "/results/writer-outage",
            expected_failure=True,
            timeout=90,
        )
        check(
            "outage_expected_connection_cause",
            "failed to connect: TTransportException"
            in (output / "writer-outage.log").read_text(),
        )
        check(
            "reader_survives_writer_outage",
            sql(f"SELECT count(*) FROM lake.{env['P15_SCHEMA']}.payments"),
            [[3]],
        )
        report["stage"] = "writer-recreate"
        previous_id = writer("ps", "-a", "-q", "thrift")
        writer("up", "-d", "--pull", "never", "--force-recreate", "thrift")
        wait_thrift()
        check("writer_container_replaced", writer("ps", "-q", "thrift") != previous_id)
        check(
            "metadata_and_commit_survived_recreate", fixture("snapshot"), before_failure
        )
        build("recovered-rerun")
        readback(updated)
        check(
            "original_fixture_unchanged",
            sql("SELECT id, amount_minor FROM lake.compat.payments ORDER BY id"),
            [[1, 2**63 - 1], [2, 0]],
        )
        report.update(status="PASS", stage="accepted")
        print(
            "PASS dbt Thrift incremental/replay/negative/recreate/Trino checks",
            flush=True,
        )
    except Exception as exc:
        report.update(
            status="FAIL",
            failure_type=type(exc).__name__,
            failure=str(exc) if isinstance(exc, AssertionError) else None,
        )
        try:
            log = writer("logs", "--no-color", "--tail", "160", "thrift")
            for value in private_values:
                log = log.replace(value, "[REDACTED]")
            (output / "thrift.log").write_text(log, encoding="utf-8")
        except Exception:
            pass
        raise
    finally:
        try:
            writer("stop", "--timeout", "30")
            report["writer_services_stopped"] = True
        finally:
            try:
                source("stop", "--timeout", "30", "postgres", "hms", "minio", "trino")
                report["catalog_services_stopped"] = True
            finally:
                if not report.get("writer_services_stopped") or not report.get(
                    "catalog_services_stopped"
                ):
                    report.update(status="FAIL", cleanup_failed=True)
                report["finished_at"] = datetime.now(UTC).isoformat()
                (output / "result.json").write_text(
                    json.dumps(report, indent=2), encoding="utf-8"
                )


if __name__ == "__main__":
    main()

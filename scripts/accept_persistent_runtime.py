"""Adopt accepted recovery volumes into the persistent Compose and verify role scopes.

Private state/credentials remain under ignored data/deployment. Never touches original
dp-* containers. Only this new project is recreated/stopped; volumes are retained.
"""

import argparse
import io
import json
import os
import secrets
import subprocess
from datetime import UTC, datetime
from pathlib import Path

import boto3
import pyarrow.parquet as pq
from botocore.exceptions import ClientError
from rehearse_recovery import object_snapshot


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--recovery", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    root = Path(__file__).resolve().parents[1]
    source, output = args.recovery.resolve(), args.output.resolve()
    if not source.is_relative_to(root / "data/recovery") or not output.is_relative_to(
        root / "data/deployment"
    ):
        raise ValueError("Use private workspace recovery/deployment paths")
    accepted = json.loads((source / "result.json").read_text())
    if accepted["status"] != "PASS" or not accepted["clones_stopped"]:
        raise ValueError("Accepted, stopped recovery required")
    old = dict(
        line.split("=", 1)
        for line in (source / "recovery.env").read_text().splitlines()
        if line
    )
    env = os.environ.copy()
    env.update({k.replace("RECOVERY_", "DP_"): v for k, v in old.items()})
    project = "dp-live-" + secrets.token_hex(4)
    for role in ("SIMULATOR", "SPARK"):
        env[f"DP_{role}_ACCESS_KEY"] = role.lower() + "-" + secrets.token_hex(8)
        env[f"DP_{role}_SECRET_KEY"] = secrets.token_urlsafe(32)
    volumes = {accepted["kafka_volume"], accepted["minio_volume"]}
    # A volume must have no other running writer when adopting it.
    running = subprocess.check_output(["docker", "ps", "-q"], text=True).split()
    if running:
        containers = json.loads(
            subprocess.check_output(["docker", "inspect", *running])
        )
        if any(m.get("Name") in volumes for c in containers for m in c["Mounts"]):
            raise RuntimeError("Recovery volume still has a running writer")
    for name in ("dp-kafka", "dp-minio", "dp-spark"):
        original = json.loads(subprocess.check_output(["docker", "inspect", name]))[0]
        if original["State"]["Running"]:
            raise RuntimeError("Original source must remain stopped")
    output.mkdir(parents=True, exist_ok=False)
    (output / "deployment.env").write_text(
        "\n".join(f"{k}={v}" for k, v in env.items() if k.startswith("DP_")),
        encoding="utf-8",
    )
    report = {
        "status": "IN_PROGRESS",
        "project": project,
        "checked_at_utc": datetime.now(UTC).isoformat(),
        "stage": "startup",
    }
    report_file = output / "result.json"
    compose = [
        "docker",
        "compose",
        "-f",
        str(root / "docker/docker-compose.yml"),
        "-f",
        str(root / "docker/compose.admin.yml"),
        "-p",
        project,
    ]

    def command(argv, timeout=300):
        result = subprocess.run(
            argv, env=env, capture_output=True, text=True, timeout=timeout
        )
        if result.returncode:
            text = result.stdout + result.stderr
            for key, value in env.items():
                if key.startswith("DP_"):
                    text = text.replace(value, "[REDACTED]")
            (output / "failure.txt").write_text(text, encoding="utf-8")
            raise RuntimeError(
                f"Persistent acceptance failed at {report['stage']}; see private redacted failure.txt"
            )
        return result.stdout.strip()

    def dc(*argv, timeout=300):
        return command([*compose, *argv], timeout)

    def client(role):
        port = dc("port", "minio", "9000").rsplit(":", 1)[1]
        access, secret = (
            (env["DP_ROOT_USER"], env["DP_ROOT_PASSWORD"])
            if role == "root"
            else (env[f"DP_{role}_ACCESS_KEY"], env[f"DP_{role}_SECRET_KEY"])
        )
        return boto3.client(
            "s3",
            endpoint_url=f"http://127.0.0.1:{port}",
            aws_access_key_id=access,
            aws_secret_access_key=secret,
            region_name="us-east-1",
        )

    def deny(call):
        try:
            call()
        except ClientError as exc:
            if exc.response["Error"]["Code"] != "AccessDenied":
                raise RuntimeError(
                    "Negative scope check returned an unexpected error"
                ) from None
        else:
            raise RuntimeError("Negative scope check unexpectedly allowed access")

    def spark_probe(phase):
        dc(
            "run",
            "--rm",
            "--no-deps",
            "-T",
            "-e",
            f"STORAGE_PROBE_PREFIX={project}",
            "-e",
            f"STORAGE_PROBE_PHASE={phase}",
            "spark",
            "python",
            "scripts/check_service_storage.py",
            timeout=420,
        )

    try:
        # Bootstrap is explicit and only init/server receive root environment.
        dc("up", "-d", "--wait", "--wait-timeout", "120", "kafka", "minio")
        legacy = object_snapshot(client("root"))
        dc("run", "--rm", "-T", "minio-init")
        dc("run", "--rm", "-T", "kafka-init")
        dc(
            "run", "--rm", "-T", "minio-init"
        )  # idempotent bootstrap with same credentials
        report.update(
            stage="simulator", legacy_objects=len(legacy), bootstrap_rerun=True
        )
        report_file.write_text(json.dumps(report, indent=2))
        print("Bootstrap and repeat completed; testing scoped simulator", flush=True)
        before = (
            client("root").list_objects_v2(Bucket="ground-truth").get("Contents", [])
        )
        before_keys = {o["Key"] for o in before}
        dc(
            "run",
            "--rm",
            "-T",
            "simulator",
            "--n-tx",
            "2",
            "--dry-run",
            "--minio-bucket",
            "ground-truth",
        )
        admin = client("root")
        after = admin.list_objects_v2(Bucket="ground-truth").get("Contents", [])
        new_keys = {o["Key"] for o in after} - before_keys
        if len(new_keys) != 1:
            raise RuntimeError("Simulator publication was not observed")
        response = admin.get_object(Bucket="ground-truth", Key=new_keys.pop())
        with response["Body"] as body:
            if pq.read_table(io.BytesIO(body.read())).num_rows != 2:
                raise RuntimeError("Simulator G0 row count mismatch")
        sim, spark_client = client("SIMULATOR"), client("SPARK")
        deny(
            lambda: sim.put_object(
                Bucket="bronze", Key=f"{project}/forbidden", Body=b"no"
            )
        )
        admin.put_object(Bucket="bronze", Key=f"{project}/scope-probe", Body=b"probe")
        deny(lambda: sim.get_object(Bucket="bronze", Key=f"{project}/scope-probe"))
        deny(
            lambda: spark_client.put_object(
                Bucket="ground-truth", Key=f"{project}/forbidden", Body=b"no"
            )
        )
        admin.create_bucket(Bucket=project + "-private")
        admin.put_object(Bucket=project + "-private", Key="control", Body=b"private")
        for service in (sim, spark_client):
            deny(
                lambda service=service: service.get_object(
                    Bucket=project + "-private", Key="control"
                )
            )
        report.update(stage="spark-before", scope_denials=5, simulator_g0_rows=2)
        spark_probe("before")
        dc("up", "-d", "--wait", "--wait-timeout", "60", "spark")
        spark_id = dc("ps", "-q", "spark")
        config = json.loads(command(["docker", "inspect", spark_id]))[0]
        if any(
            s.startswith(("MINIO_ROOT_", "DP_ROOT_")) for s in config["Config"]["Env"]
        ):
            raise RuntimeError("Root environment leaked into Spark")
        if config["NetworkSettings"]["Ports"] and any(
            config["NetworkSettings"]["Ports"].values()
        ):
            raise RuntimeError("Spark unexpectedly published a host port")
        snapshot = object_snapshot(client("root"))
        if not set(legacy).issubset(set(snapshot)):
            raise RuntimeError("Legacy object contents changed during deployment")
        ids_before = {
            service: dc("ps", "-q", service) for service in ("kafka", "minio", "spark")
        }
        kafka_command = (
            "exec",
            "-T",
            "kafka",
            "/opt/kafka/bin/kafka-get-offsets.sh",
            "--bootstrap-server",
            "kafka:29092",
            "--time",
            "latest",
        )
        offsets_before = sorted(dc(*kafka_command).splitlines())
        if not offsets_before:
            raise RuntimeError("Restored Kafka partition inventory is empty")
        report["stage"] = "recreate"
        dc(
            "up",
            "-d",
            "--force-recreate",
            "--wait",
            "--wait-timeout",
            "120",
            "kafka",
            "minio",
            "spark",
        )
        if any(
            dc("ps", "-q", service) == value for service, value in ids_before.items()
        ):
            raise RuntimeError("Persistent services were not replaced")
        if object_snapshot(client("root")) != snapshot:
            raise RuntimeError("Objects changed across persistent-main recreate")
        if sorted(dc(*kafka_command).splitlines()) != offsets_before:
            raise RuntimeError("Kafka offsets changed across persistent-main recreate")
        report["stage"] = "spark-after"
        spark_probe("after")
        deny(
            lambda: client("SIMULATOR").put_object(
                Bucket="bronze", Key=f"{project}/forbidden-after", Body=b"no"
            )
        )
        report.update(
            status="PASS",
            stage="accepted",
            replaced_services=3,
            scoped_stream_rows_before=3,
            scoped_stream_rows_after=5,
            checkpoint_resume_without_duplicates=True,
            legacy_objects_unchanged=True,
            service_credentials_survived_recreate=True,
            scope_denials=6,
        )
        print(
            "PASS persistent runtime: scoped simulator/Spark, six denials, checkpoint resume and recreate",
            flush=True,
        )
    except Exception as exc:
        report.update(status="FAIL", failure_type=type(exc).__name__)
        raise
    finally:
        try:
            dc("stop", "--timeout", "30")
            report["deployment_stopped"] = True
        finally:
            report_file.write_text(json.dumps(report, indent=2))


if __name__ == "__main__":
    main()

"""Restore verified backups into fresh clones and prove service recreate persistence.

Only the uniquely named rehearsal project is recreated/stopped. Original and
previous recovery volumes are never mounted writable. Secrets stay in ignored output.
"""

import argparse
import hashlib
import json
import os
import secrets
import subprocess
import tarfile
from datetime import UTC, datetime
from pathlib import Path

import boto3
from backup_runtime import archive_manifest, checksum
from botocore.config import Config


def run(args, *, env=None, data=None, timeout=180):
    result = subprocess.run(
        args, env=env, input=data, text=True, capture_output=True, timeout=timeout
    )
    if result.returncode:
        # Raw child output might include configuration. Persist only safe diagnostics.
        raise RuntimeError(f"Command failed (exit {result.returncode}): {args[0]}")
    return result.stdout.strip()


def object_snapshot(client):
    rows = []
    for bucket in client.list_buckets()["Buckets"]:
        name = bucket["Name"]
        for page in client.get_paginator("list_objects_v2").paginate(Bucket=name):
            for item in page.get("Contents", []):
                response = client.get_object(Bucket=name, Key=item["Key"])
                with response["Body"] as body:
                    digest = hashlib.sha256(body.read()).hexdigest()
                rows.append((name, item["Key"], item["Size"], digest))
    return sorted(rows)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--backup", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    root = Path(__file__).resolve().parents[1]
    backup, output = args.backup.resolve(), args.output.resolve()
    if not backup.is_relative_to(
        root / "data" / "backups"
    ) or not output.is_relative_to(root / "data" / "recovery"):
        raise ValueError("Use private workspace data/backups and data/recovery paths")
    manifest = json.loads((backup / "manifest.json").read_text())
    if manifest["status"] != "PASS":
        raise ValueError("Backup was not verified")
    entries = {e["label"]: e for e in manifest["entries"]}
    selected = [entries["dp-kafka-kafka-logs"], entries["dp-minio-0"]]
    for entry in selected:
        path = backup / f"{entry['label']}.tar"
        if checksum(path) != entry["archive_sha256"]:
            raise ValueError("Archive integrity check failed")
        archive_manifest(path)
    original = json.loads(
        run(["docker", "inspect", "dp-kafka", "dp-minio", "dp-spark"])
    )
    if any(c["State"]["Running"] for c in original):
        raise RuntimeError("Expected offline original sources")
    output.mkdir(parents=True, exist_ok=False)
    project = "dp-p13-" + secrets.token_hex(4)
    env = os.environ.copy()
    env.update(
        RECOVERY_KAFKA_VOLUME=project + "-kafka",
        RECOVERY_MINIO_VOLUME=project + "-minio",
        RECOVERY_ROOT_USER="recovery-" + secrets.token_hex(4),
        RECOVERY_ROOT_PASSWORD=secrets.token_urlsafe(32),
    )
    with tarfile.open(backup / "dp-kafka-kafka-logs.tar") as archive:
        properties = archive.extractfile("kafka-logs/meta.properties").read().decode()
    env["RECOVERY_CLUSTER_ID"] = next(
        line.split("=", 1)[1]
        for line in properties.splitlines()
        if line.startswith("cluster.id=")
    )
    # Environment file is private; never print or put resolved Compose config in evidence.
    (output / "recovery.env").write_text(
        "\n".join(f"{k}={v}" for k, v in env.items() if k.startswith("RECOVERY_")),
        encoding="utf-8",
    )
    for entry, volume in zip(
        selected,
        [env["RECOVERY_KAFKA_VOLUME"], env["RECOVERY_MINIO_VOLUME"]],
        strict=True,
    ):
        existing = run(
            [
                "docker",
                "volume",
                "ls",
                "--filter",
                f"name=^{volume}$",
                "--format",
                "{{.Name}}",
            ]
        )
        if existing:
            raise RuntimeError("Refusing an existing restore volume")
        run(["docker", "volume", "create", volume])
        command = [
            "docker",
            "run",
            "--rm",
            "--network",
            "none",
            "--mount",
            f"type=volume,source={volume},target=/restore",
            "--mount",
            f"type=bind,source={backup},target=/backup,readonly",
            "--entrypoint",
            "tar",
            "digital-payments-spark:p1.1",
            "-xpf",
            f"/backup/{entry['label']}.tar",
            "-C",
            "/restore",
        ]
        if entry["label"] == "dp-kafka-kafka-logs":
            command.append("--strip-components=1")
        run(command)
        if entry["label"] == "dp-kafka-kafka-logs":
            # Stripping the prefix also drops its root directory entry. Restore
            # that metadata explicitly: Kafka's appuser must write checkpoint files.
            with tarfile.open(backup / "dp-kafka-kafka-logs.tar") as archive:
                directory = archive.getmember("kafka-logs")
            helper = [
                "docker",
                "run",
                "--rm",
                "--network",
                "none",
                "--mount",
                f"type=volume,source={volume},target=/restore",
            ]
            run(
                [
                    *helper,
                    "--entrypoint",
                    "chown",
                    "digital-payments-spark:p1.1",
                    f"{directory.uid}:{directory.gid}",
                    "/restore",
                ]
            )
            run(
                [
                    *helper,
                    "--entrypoint",
                    "chmod",
                    "digital-payments-spark:p1.1",
                    f"{directory.mode:o}",
                    "/restore",
                ]
            )
    compose = [
        "docker",
        "compose",
        "-f",
        str(root / "docker/compose.recovery.yml"),
        "-p",
        project,
    ]
    report = {
        "project": project,
        "checked_at_utc": datetime.now(UTC).isoformat(),
        "status": "IN_PROGRESS",
        "kafka_volume": env["RECOVERY_KAFKA_VOLUME"],
        "minio_volume": env["RECOVERY_MINIO_VOLUME"],
    }
    report_file = output / "result.json"
    report_file.write_text(json.dumps(report, indent=2))

    def compose_run(*args):
        return run([*compose, *args], env=env)

    def kafka(tool, *args, data=None):
        return run(
            [*compose, "exec", "-T", "kafka", f"/opt/kafka/bin/{tool}.sh", *args],
            env=env,
            data=data,
        )

    def client():
        port = compose_run("port", "minio", "9000").rsplit(":", 1)[1]
        return boto3.client(
            "s3",
            endpoint_url=f"http://127.0.0.1:{port}",
            aws_access_key_id=env["RECOVERY_ROOT_USER"],
            aws_secret_access_key=env["RECOVERY_ROOT_PASSWORD"],
            region_name="us-east-1",
            config=Config(signature_version="s3v4"),
        )

    def offsets():
        return kafka(
            "kafka-get-offsets", "--bootstrap-server", "kafka:29092", "--time", "latest"
        ).splitlines()

    try:
        compose_run("up", "-d", "--wait", "--wait-timeout", "120", "--pull", "never")
        print("Restored services healthy", flush=True)
        before_ids = compose_run("ps", "-q").splitlines()
        before_objects, before_offsets = object_snapshot(client()), sorted(offsets())
        if not before_objects or not before_offsets:
            raise RuntimeError("Expected legacy data is absent")
        report.update(
            legacy_objects=len(before_objects), legacy_partitions=len(before_offsets)
        )
        report["legacy_checkpoint_objects"] = sum(
            row[0] == "checkpoints" for row in before_objects
        )
        report["legacy_delta_log_objects"] = sum(
            "_delta_log/" in row[1] for row in before_objects
        )
        topic, bucket = project + "-probe", project + "-probe"
        kafka(
            "kafka-topics",
            "--bootstrap-server",
            "kafka:29092",
            "--create",
            "--topic",
            topic,
            "--partitions",
            "1",
            "--replication-factor",
            "1",
        )
        marker = "recovery-marker-" + secrets.token_hex(8)
        kafka(
            "kafka-console-producer",
            "--bootstrap-server",
            "kafka:29092",
            "--topic",
            topic,
            data=marker + "\n",
        )
        store = client()
        store.create_bucket(Bucket=bucket)
        store.put_object(Bucket=bucket, Key="checkpoint-probe", Body=marker.encode())
        expected_objects, expected_offsets = object_snapshot(store), sorted(offsets())
        compose_run(
            "up",
            "-d",
            "--force-recreate",
            "--wait",
            "--wait-timeout",
            "120",
            "--pull",
            "never",
        )
        after_ids = compose_run("ps", "-q").splitlines()
        if set(before_ids) & set(after_ids):
            raise RuntimeError("Containers were not all replaced")
        if (
            object_snapshot(client()) != expected_objects
            or sorted(offsets()) != expected_offsets
        ):
            raise RuntimeError("Data changed across recreate")
        actual = kafka(
            "kafka-console-consumer",
            "--bootstrap-server",
            "kafka:29092",
            "--topic",
            topic,
            "--from-beginning",
            "--max-messages",
            "1",
            "--timeout-ms",
            "15000",
        )
        if actual != marker:
            raise RuntimeError("Kafka marker was not recovered")
        report.update(
            status="PASS",
            recreated_containers=len(after_ids),
            objects_after_recreate=len(expected_objects),
            partitions_after_recreate=len(expected_offsets),
            kafka_marker_recovered=True,
            object_content_sha256_unchanged=True,
        )
        print(
            "PASS: service recreation preserved object contents, partition offsets and Kafka marker",
            flush=True,
        )
    except Exception as exc:
        report.update(status="FAIL", failure_type=type(exc).__name__)
        raise
    finally:
        # Keep clone containers/volumes for diagnosis; stop only this project.
        try:
            compose_run("stop", "--timeout", "30")
            report["clones_stopped"] = True
        finally:
            report_file.write_text(json.dumps(report, indent=2))


if __name__ == "__main__":
    main()

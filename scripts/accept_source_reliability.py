"""Create a disposable broker, stop it, replay retained envelopes and expire probe offsets."""

import argparse
import base64
import json
import subprocess
import time
import uuid
from pathlib import Path


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    root = Path(__file__).resolve().parents[1]
    output = args.output.resolve()
    if not output.is_relative_to(root / ".tmp"):
        raise ValueError("Use workspace .tmp for isolated probe outputs")
    output.mkdir(parents=True, exist_ok=False)
    name = "dp-p14-" + uuid.uuid4().hex[:8]

    def run(*args, timeout=180):
        result = subprocess.run(
            ["docker", *args], capture_output=True, text=True, timeout=timeout
        )
        if result.returncode:
            (output / "failure.log").write_text(result.stdout + result.stderr)
            raise RuntimeError("Probe command failed; see private failure.log")
        return result.stdout.strip()

    run("network", "create", name)
    created = False
    try:
        run(
            "run",
            "-d",
            "--name",
            name,
            "--network",
            name,
            "--network-alias",
            "kafka",
            "-e",
            f"CLUSTER_ID={base64.urlsafe_b64encode(uuid.uuid4().bytes).decode().rstrip('=')}",
            "-e",
            "KAFKA_NODE_ID=1",
            "-e",
            "KAFKA_PROCESS_ROLES=broker,controller",
            "-e",
            "KAFKA_LISTENERS=INTERNAL://:29092,CONTROLLER://:9093",
            "-e",
            "KAFKA_ADVERTISED_LISTENERS=INTERNAL://kafka:29092",
            "-e",
            "KAFKA_LISTENER_SECURITY_PROTOCOL_MAP=INTERNAL:PLAINTEXT,CONTROLLER:PLAINTEXT",
            "-e",
            "KAFKA_CONTROLLER_QUORUM_VOTERS=1@kafka:9093",
            "-e",
            "KAFKA_CONTROLLER_LISTENER_NAMES=CONTROLLER",
            "-e",
            "KAFKA_INTER_BROKER_LISTENER_NAME=INTERNAL",
            "-e",
            "KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR=1",
            "-e",
            "KAFKA_AUTO_CREATE_TOPICS_ENABLE=false",
            "apache/kafka:3.8.0",
        )
        created = True

        def ready():
            for _ in range(30):
                test = subprocess.run(
                    [
                        "docker",
                        "exec",
                        name,
                        "/opt/kafka/bin/kafka-topics.sh",
                        "--bootstrap-server",
                        "kafka:29092",
                        "--list",
                    ],
                    capture_output=True,
                    timeout=15,
                )
                if test.returncode == 0:
                    return
                time.sleep(1)
            raise RuntimeError("Disposable broker failed readiness")

        def probe(mode):
            run(
                "run",
                "--rm",
                "--network",
                name,
                "--memory",
                "6g",
                "--cpus",
                "2",
                "-e",
                "PYSPARK_SUBMIT_ARGS=--master local[2] --driver-memory 2g pyspark-shell",
                "--mount",
                f"type=bind,source={root / 'src'},target=/app/src,readonly",
                "--mount",
                f"type=bind,source={root / 'scripts'},target=/app/scripts,readonly",
                "--mount",
                f"type=bind,source={output},target=/reports",
                "--entrypoint",
                "python",
                "digital-payments-spark:p1.1",
                "scripts/check_source_reliability.py",
                mode,
                timeout=240,
            )
            print(f"{mode}: PASS", flush=True)

        ready()
        run("stop", "--time", "10", name)
        probe("outage")
        run("start", name)
        ready()
        probe("recovery")
        probe("loss")
        summary = {
            mode: json.loads((output / f"{mode}.json").read_text())
            for mode in ("outage", "recovery", "loss")
        }
        (output / "result.json").write_text(
            json.dumps({"status": "PASS", "checks": summary}, indent=2)
        )
    finally:
        if created:
            run("rm", "-fv", name)
        run("network", "rm", name)


if __name__ == "__main__":
    main()

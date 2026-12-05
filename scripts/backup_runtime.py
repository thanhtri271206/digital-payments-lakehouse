"""Snapshot stopped legacy services and verify restores into NEW named volumes.

Does not recreate/start/delete source containers or mount their volumes writable.
Archives may contain credentials: keep output under ignored data/backups, never commit.
"""

import argparse
import hashlib
import json
import subprocess
import tarfile
from datetime import UTC, datetime
from pathlib import Path, PurePosixPath

IMAGE = "digital-payments-spark:p1.1"


def docker(*args):
    return subprocess.check_output(["docker", *args], text=True).strip()


def archive_manifest(path):
    result = {}
    with tarfile.open(path) as archive:
        for item in archive:
            name = PurePosixPath(item.name)
            if name.is_absolute() or ".." in name.parts:
                raise ValueError("Unsafe archive path")
            if item.issym() or item.islnk():
                target = PurePosixPath(item.linkname)
                if target.is_absolute() or ".." in target.parts:
                    raise ValueError("Unsafe archive link")
            if not (item.isfile() or item.isdir() or item.issym() or item.islnk()):
                raise ValueError("Unsupported archive member")
            key = str(name)
            if key == ".":
                continue  # Extraction mount root is not a member of docker-cp archives.
            if key in result:
                raise ValueError("Duplicate archive member")
            digest = None
            if item.isfile():
                with archive.extractfile(item) as source:
                    digest = hashlib.file_digest(source, "sha256").hexdigest()
            result[key] = {
                "type": item.type.decode(),
                "size": item.size,
                "mode": item.mode,
                "uid": item.uid,
                "gid": item.gid,
                "link": item.linkname,
                "sha256": digest,
            }
    return result


def checksum(path):
    with path.open("rb") as source:
        return hashlib.file_digest(source, "sha256").hexdigest()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    root = Path(__file__).resolve().parents[1]
    output = args.output.resolve()
    if not output.is_relative_to(root / "data" / "backups"):
        raise ValueError("Backups must stay under ignored workspace data/backups")
    # Check all writers before creating any backup or restore target.
    containers = json.loads(docker("inspect", "dp-kafka", "dp-minio", "dp-spark"))
    if any(c["State"]["Running"] for c in containers):
        raise RuntimeError("Stop all source writers before offline backup")
    output.mkdir(parents=True, exist_ok=False)
    entries = []
    for container in containers:
        name = container["Name"].lstrip("/")
        if name == "dp-spark":
            continue
        for index, mount in enumerate(container["Mounts"]):
            if mount["Type"] != "volume":
                raise RuntimeError("Unexpected mount; review backup scope")
            label = f"{name}-{index}"
            path = output / f"{label}.tar"
            docker(
                "run",
                "--rm",
                "--network",
                "none",
                "--mount",
                f"type=volume,source={mount['Name']},target=/source,readonly",
                "--mount",
                f"type=bind,source={output},target=/backup",
                "--entrypoint",
                "tar",
                IMAGE,
                "-cpf",
                f"/backup/{path.name}",
                "-C",
                "/source",
                ".",
            )
            entries.append(
                {
                    "label": label,
                    "source_container": name,
                    "source_volume": mount["Name"],
                    "destination": mount["Destination"],
                }
            )
    # Kafka actually uses its writable /tmp layer; declared /var/lib volume is empty.
    # Preserve historical Spark fixtures, excluding unrelated JVM/Hadoop scratch links.
    for name, source in [
        ("dp-kafka", "/tmp/kafka-logs"),
        ("dp-spark", "/tmp/pytest-silver-31"),
        ("dp-spark", "/tmp/pytest-silver-32"),
        ("dp-spark", "/tmp/pytest-silver-32-regression"),
    ]:
        label = f"{name}-{Path(source).name}"
        with (output / f"{label}.tar").open("wb") as target:
            subprocess.run(
                ["docker", "cp", f"{name}:{source}", "-"], stdout=target, check=True
            )
        entry = {"label": label, "source_container": name, "destination": source}
        if name == "dp-spark":
            # Pytest's *current aliases point to absolute old paths. Retain raw
            # archive, restore regular evidence files without these convenience links.
            raw = output / f"{label}.source.tar"
            (output / f"{label}.tar").rename(raw)
            omitted = []
            with (
                tarfile.open(raw) as original,
                tarfile.open(output / f"{label}.tar", "w") as clean,
            ):
                for member in original:
                    if member.issym():
                        omitted.append(member.name)
                        continue
                    content = original.extractfile(member) if member.isfile() else None
                    clean.addfile(member, content)
                    if content:
                        content.close()
            entry.update(source_archive_sha256=checksum(raw), omitted_aliases=omitted)
        entries.append(entry)
    report = {
        "checked_at_utc": datetime.now(UTC).isoformat(),
        "status": "IN_PROGRESS",
        "entries": entries,
    }
    report_path = output / "manifest.json"
    for entry in entries:
        label = entry["label"]
        path = output / f"{label}.tar"
        expected = archive_manifest(path)
        entry.update(
            archive_sha256=checksum(path),
            archive_bytes=path.stat().st_size,
            files=sum(v["type"] == "0" for v in expected.values()),
        )
        # Recoverability requires a real restore, not only checking a tar exit code.
        volume = f"dp-recovery-{output.name}-{label}"
        if docker(
            "volume", "ls", "--filter", f"name=^{volume}$", "--format", "{{.Name}}"
        ):
            raise RuntimeError("Restore target already exists; refusing overwrite")
        docker("volume", "create", volume)
        entry["restore_volume"] = volume
        report_path.write_text(json.dumps(report, indent=2), encoding="utf-8")
        docker(
            "run",
            "--rm",
            "--network",
            "none",
            "--mount",
            f"type=volume,source={volume},target=/restore",
            "--mount",
            f"type=bind,source={output},target=/backup,readonly",
            "--entrypoint",
            "tar",
            IMAGE,
            "-xpf",
            f"/backup/{path.name}",
            "-C",
            "/restore",
        )
        verification = output / f"{label}-restored.tar"
        docker(
            "run",
            "--rm",
            "--network",
            "none",
            "--mount",
            f"type=volume,source={volume},target=/source,readonly",
            "--mount",
            f"type=bind,source={output},target=/backup",
            "--entrypoint",
            "tar",
            IMAGE,
            "-cpf",
            f"/backup/{verification.name}",
            "-C",
            "/source",
            ".",
        )
        if archive_manifest(verification) != expected:
            raise RuntimeError(f"Restore mismatch: {label}")
        if checksum(path) != entry["archive_sha256"]:
            raise RuntimeError("Source archive changed during verification")
        entry["restore_verified"] = True
        report_path.write_text(json.dumps(report, indent=2), encoding="utf-8")
        print(f"{label}: restored and verified ({entry['files']} files)", flush=True)
    report["status"] = "PASS"
    report_path.write_text(json.dumps(report, indent=2), encoding="utf-8")
    print("PASS: offline backups and new-volume restores; source services unchanged")


if __name__ == "__main__":
    main()

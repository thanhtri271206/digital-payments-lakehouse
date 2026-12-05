# Legacy runtime offline backup / restore

This P1.3 prerequisite snapshots existing stopped dp-kafka/dp-minio volume mounts,
Kafka's actual `/tmp/kafka-logs` writable-layer data, and historical Spark fixture
directories. It is scoped to this inspected legacy layout, not a generic backup agent.

From repository root with authorized host Python/Docker visibility:

```powershell
& .venv-app/Scripts/python.exe scripts/backup_runtime.py --output data/backups/UNIQUE-RUN-NAME
if ($LASTEXITCODE -ne 0) { throw 'Backup/restore verification failed; retain partial artifacts' }
```

Choose a new output name each attempt. The script refuses an existing output
directory, a path outside ignored workspace `data/backups`, running source
containers, an existing recovery volume, unsafe archive paths/links, unsupported
members, duplicate names or mismatched restored content/metadata.

Source volumes are mounted read-only in network-disabled helpers. Writable-layer
archives use `docker cp` from stopped containers. Each archive is restored into a
new named volume, recaptured read-only and compared by per-file SHA256 and metadata.
Archive SHA256 is rechecked after verification. Raw Spark archives retain absolute
pytest aliases; safe restore archives omit these aliases only. No source deletion,
service restart, original mount change or automatic cleanup occurs.

`manifest.json` records PASS only after every restore matches. On failure retain
the partial manifest, archives and recovery targets for diagnosis. Backups can
contain credentials and must remain ignored/private. Keep disk capacity for source,
backup, raw Spark copies, recapture and recovery volumes; this is a local recovery
copy, not an off-machine disaster-recovery solution.

Do not point Compose at these volumes without reviewing archive layout and
testing restored services. Kafka data is under `kafka-logs/` in the recovery volume,
whereas MinIO data is at its recovery volume root. Mounting a backup tar or the
wrong root path is not a valid migration. Never use `down -v` or volume prune as
a shortcut. Original containers and volumes remain rollback sources.

[Evidence](../evidence/P1.3/2026-12-03-backup-restore.md).

Follow-on [service startup/recreate rehearsal](service_recovery.md) has now been
accepted on separate clones; it handles Kafka prefix and volume-root ownership.

# P1.3b — Clone startup and recreation

Prerequisite: [accepted offline backups](backup_restore.md). Run from repository
root with the verified application Python and authorized Docker access:

```powershell
& .venv-app/Scripts/python.exe scripts/rehearse_recovery.py --backup data/backups/p1-3-20261203-v3 --output data/recovery/UNIQUE-ATTEMPT
if ($LASTEXITCODE -ne 0) { throw 'Rehearsal failed; inspect safe result.json and retain private artifacts' }
```

Use a new output directory each attempt. The helper checks archive SHA256 and
safe archive members before restoring into fresh UUID-scoped named volumes.
Kafka's `kafka-logs/` prefix is stripped; its directory ownership/mode is explicitly
applied to the volume root. MinIO uses archive root. Prior backups/recovery volumes
and original containers are not changed.

[Recovery Compose](../../docker/compose.recovery.yml) requires explicit external
volume names, cluster ID and generated MinIO credentials. Missing variables fail
configuration; missing external volumes fail startup. It cannot silently create
empty volumes. The helper supplies these settings only to the clone project;
never print `recovery.env`, resolved Compose config or container environment.

The helper starts and waits for both healthchecks, snapshots existing objects and
partition latest offsets, writes dedicated probe data, force-recreates both service
containers and compares snapshots/marker. It stops only its own project in `finally`.
Named volumes and stopped containers are retained for diagnosis, not pruned.

Inspect `data/recovery/UNIQUE-ATTEMPT/result.json` for safe counts/project identity.
Credentials and any restored data are private/ignored. Do not commit them. The
source backups plus failed attempts consume disk; later retention decisions must
identify exact artifacts rather than using blanket Docker prune or `down -v`.

Kafka is internal-only, and MinIO's S3 endpoint is bound to a random loopback
inspection port. The MinIO console is not published. These boundaries apply to
the rehearsal project, not to the unchanged legacy main Compose stack.

This does not resume Spark checkpoints, prove every historical Kafka payload or
complete P1.3 credential/config acceptance. See [evidence](../evidence/P1.3/2026-12-03-service-recreate.md).

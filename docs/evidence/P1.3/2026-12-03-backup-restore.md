# P1.3a — Offline backup and restore acceptance

- Scope: prerequisite data preservation within P1.3; **this batch accepted**,
  **P1.3 remains PARTIAL**. No Compose recreation, credential/config remediation
  or application-level restored-service acceptance is claimed.
- Manifest timestamp: 2026-12-03T14:47:02.804698+00:00 (21:47 +07).
- Host Python 3.12.10; Docker 29.7.2; helper `digital-payments-spark:p1.1`.
- Original dp-kafka, dp-minio and dp-spark were exited before/after backup.
  Existing dirty work and unrelated containers/volumes preserved.

## Findings that change the migration plan

`docker inspect` found three Kafka anonymous volumes and one MinIO volume.
The three Kafka volumes (including `/var/lib/kafka/data`) contained no files.
Broker data instead exists in the container writable layer `/tmp/kafka-logs`.
Mounting a new empty named volume at the declared location would not preserve it.
MinIO `/data` contains 225 files including object-store metadata and persisted
pipeline objects. Historical local Spark fixtures/checkpoints also live in its
writable layer under three `/tmp/pytest-silver-*` directories.

## Actual checks

| Command/check | Observed | Exit / interpretation |
| --- | --- | --- |
| `docker inspect dp-kafka dp-minio dp-spark --format ...Mounts...` and filtered `docker diff` | Mounts and actual Kafka writable path identified | 0; inventory, not service health |
| `python scripts/backup_runtime.py --output data/backups/p1-3-20261203` | Four volume restores verified; Spark full `/tmp` archive rejected for external symlink | 1; incomplete attempt retained |
| Same script with output `data/backups/p1-3-20261203-v2` | Kafka actual logs included; restore comparison rejected extra extraction-root `.` entry | 1; incomplete attempt retained; diagnostic confirmed zero changed shared entries |
| Same script with output `data/backups/p1-3-20261203-v3` | Eight archives restored into new named volumes; all file bytes/type/ownership/mode/link metadata matched | 0; PASS |
| `python -m pytest tests/unit --fail-on-skip -q -p no:cacheprovider --junitxml=.tmp/p1-3-unit.xml` | 54 tests passed, zero fail/error/skip | 0; includes four new hash/path/link safety tests |
| Ruff check and format over `src tests scripts` | Passed; 22 files formatted | 0 |

Final backup: **8 archives, 633 regular files, 153,136,128 archive bytes**:
3 empty Kafka volume snapshots; 46 actual Kafka log files; 225 MinIO files;
54 + 208 + 100 historical Spark files. Raw Spark archives retain 19 absolute
pytest convenience aliases; restore archives omit only these symlinks. All regular
checkpoint/evidence files are retained. Extraction mount root `.` is excluded
from manifest equality; archived directory/file metadata otherwise compared.

- [Actual manifest](backup-restore-manifest.json): archive SHA256, sizes, source
  volume/container identities, recovery volume names and per-entry verification.
- [Actual JUnit](unit.xml).
- Raw archives, restored tar recaptures and prior failed attempts remain under
  ignored `data/backups/`. They may contain credentials: not committed or printed.
- Recovery volumes are intentionally retained. They are copies, not live-service
  mount replacements. No original container/volume was removed or started.

## Acceptance boundary and next work

This proves offline file-level recoverability, not that Kafka/MinIO start from
the restored volumes, nor Spark resumes those checkpoints without duplicates.
Do not claim P1.3 DONE. Next: explicit data-layout migration (Kafka requires care
with archive's `kafka-logs/` prefix), named volume mapping, restored-service
startup/recreate acceptance, healthchecks, config precedence, bootstrap/service
credentials and network boundaries. Use clones, retain originals until accepted.

Context7 used `/docker/compose` for volume/network semantics. No model/cloud
API, key disclosure, billing or GitHub publishing action.

[Runbook](../../planning/backup_restore.md) ·
[Learning](../../learning/P1.3/2026-12-03-backup-restore.md).

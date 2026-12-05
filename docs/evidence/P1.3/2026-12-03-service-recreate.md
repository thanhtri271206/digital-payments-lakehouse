# P1.3b — Restored service recreation acceptance

- Checked: 2026-12-03, final source-state check 22:18:40 +07:00.
- Scope: next dependency after P1.3a: run Kafka/MinIO from real backups and
  verify persistent state after replacing the clone containers. P1.3 stays PARTIAL.
- Environment: Python 3.12.10, Docker 29.7.2, Compose v5.3.1; Kafka 3.8.0,
  existing `pgsty/silo:latest`, helper `digital-payments-spark:p1.1`.
- Backup input: `data/backups/p1-3-20261203-v3`, verified Kafka log and MinIO
  archive SHA256 against its manifest before each rehearsal. Original dp-kafka,
  dp-minio and dp-spark were exited before and after; neither original nor P1.3a
  recovery volume was mounted writable. Fresh UUID-scoped volumes used per attempt.

## Actual commands and outcomes

| Check | Observed | Exit / evidence |
| --- | --- | --- |
| `python scripts/rehearse_recovery.py --backup data/backups/p1-3-20261203-v3 --output data/recovery/p1-3-recreate-01` | Clone Kafka failed to write replication checkpoint; MinIO healthcheck passed; clones stopped | 1, [original result](recreate/attempt-01.json) |
| Same command with `--output data/recovery/p1-3-recreate-02` after ownership correction | Services healthy, two container IDs replaced by force-recreate, checks below passed; clones stopped | 0, [original result](recreate/attempt-02.json) |
| `python -m pytest tests/unit --fail-on-skip -q -p no:cacheprovider --junitxml=.tmp/p1-3-recovery-unit.xml` | 56 passed in 1.35s, no fail/error/skip | 0, [actual JUnit](recreate/unit.xml) |
| Ruff check / format over `src tests scripts` | Passed; 24 files already formatted | 0 each |
| Recovery Compose `config --quiet` with all RECOVERY_* variables removed | Missing required configuration rejected before deployment | 1 expected; validator exited 0 |
| `docker inspect` source states and final `docker ps` | All original sources still exited; no running clones remained | 0 |
| Final documentation/evidence integrity and diff | 81 relative links across 9 documents valid; archived result JSONs match original bytes; diff check passed | 0 |

The helper invokes `docker compose ... up -d --wait --wait-timeout 120 --pull never`,
then repeats with `--force-recreate`. Before/after container ID sets must be disjoint.
It uses `kafka-get-offsets --time latest`, `kafka-console-producer` and
`kafka-console-consumer` in the cloned broker. MinIO snapshots paginate and read
every current object, comparing bucket/key/size/SHA256, not ETag or counts alone.

## Accepted behavior

- 172 legacy objects were readable, including 10 checkpoint objects and 9 objects
  under Delta log paths. All current object bytes were unchanged after recreation.
- Latest offsets for 6 legacy partitions were preserved. A new one-partition test
  topic and object marker were written before replacement: final totals 7
  partitions and 173 objects. Kafka marker was consumed and matched afterward.
- Kafka's archive prefix was stripped into the named volume mounted at explicit
  `KAFKA_LOG_DIRS=/var/lib/kafka/data`. Original cluster ID was read from the backup's
  `meta.properties` and supplied to the cloned broker; it was not reformatted.
- MinIO data restored at volume root; a newly generated non-default root identity
  and password worked. Credentials remain only in ignored `data/recovery/.../recovery.env`.
- Kafka has no published host port. MinIO exposes only its S3 inspection endpoint
  at a random loopback port; console is not published. The data network is internal.

## Failure and correction retained

Attempt 01 failed with `Permission denied` on
`/var/lib/kafka/data/replication-offset-checkpoint.tmp`. `--strip-components=1`
had correctly stripped the data prefix but also omitted its directory metadata,
leaving a root-owned mount root. Attempt 02 explicitly restored that directory's
numeric uid/gid/mode from the archive on the **new clone volume only**. It passed.
Raw original archives, both attempts' volumes/containers and private run files remain
available. Sources were not chowned, remounted, started or removed.
An initial import-order lint issue was corrected before final lint acceptance.

## Limits and progress consequence

P1.3b accepted. This is real restored-service recreation, not only file-level tar
verification. It verifies current S3 object content (including checkpoint files),
partition latest offsets and a produced/consumed marker. It does not prove
historical Kafka payload equality, versioned/deleted S3 object preservation or a
Spark streaming restart without duplicates. No Spark pipeline code was changed;
the P1.2 integration counts remain historical for this batch.

The legacy main Compose file remains unchanged. The separate recovery Compose is
a verified migration candidate, not a switched-over live deployment. Remaining
P1.3 work: unified CLI > env > config, bootstrap versus service credentials,
non-default credentials across init/simulator/Spark and deliberate adoption of the
persistent layout. Full serving governance and exact image matrix remain later gates.
No model/cloud API, billing, real data export or GitHub publishing action.

Context7: Compose `/docker/compose`, boto3 `/boto/boto3`; Kafka 3.8.0 docs requested
from `/apache/kafka`, closest indexed 3.9.2 served. Runtime remains Kafka 3.8.0;
CLI behavior was verified on that actual image.

[Runbook](../../planning/service_recovery.md) ·
[Learning](../../learning/P1.3/2026-12-03-service-recreate.md).

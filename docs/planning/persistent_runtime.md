# Accepted persistent local runtime — P1.3

The main `docker/docker-compose.yml` now uses external named volumes, an explicit
Kafka data path and cluster identity, healthchecks, internal data networking and
separate MinIO identities. The prior Compose file is preserved byte-for-byte as
`docker/compose.legacy.yml` for historical reference; do not run it against the
adopted volumes or alongside the persistent project.

## Restore and deploy

Do not run an empty-volume reset. First use the accepted [backup](backup_restore.md)
and [recovery rehearsal](service_recovery.md). The adoption helper requires a PASS
recovery result and no running writer on its volumes. It adopts those clones,
never the original dp-* volumes. Choose a new private output directory:

```powershell
& .venv-app/Scripts/python.exe scripts/accept_persistent_runtime.py --recovery data/recovery/p1-3-recreate-02 --output data/deployment/UNIQUE-ATTEMPT
if ($LASTEXITCODE -ne 0) { throw 'Acceptance failed; retain private diagnostics' }
```

This provisions and verifies the persistent main deployment, force-recreates its
Kafka/MinIO/Spark containers, and stops that project on completion. It retains
external volumes, stopped containers and generated private credentials for later
continuation. Original containers, archives and backups remain rollback sources.
The simulator is an explicit tools-profile job, not a continuously running producer.

The completed run is under `data/deployment/p1-3-accept-01`. Read its safe
`result.json` to obtain the project name. Private `deployment.env` has the required
DP_* variables. Resume using **the same project name and env file**:

```powershell
docker compose --env-file data/deployment/p1-3-accept-01/deployment.env -f docker/docker-compose.yml -p dp-live-4bd797d2 up -d --wait
```

Do not print the env file or resolved Compose configuration. Do not change the
project name casually: a second project could otherwise write the same volumes.
The helper checks running writers before adoption; direct Docker commands bypass
that helper safeguard. Normal operation must maintain one writer topology.

## Bootstrap and permissions

`minio-init` explicitly receives root/bootstrap credentials and both service
identities. `bootstrap-storage.sh` creates required buckets/users and attaches
versioned policies. It uses `set -eu`, no shell tracing, and stops on failure.
It was successfully run repeatedly with unchanged inputs. Updating credentials or
policy content is an operator action, not automatic rotation or full IAM lifecycle.

| Identity | Allowed storage behavior | Verified denial |
| --- | --- | --- |
| Simulator | List G0 bucket; publish G0 objects | Cannot put/get Bronze or read private control bucket |
| Spark | Read G0; read/write/delete Bronze/Silver/Gold/checkpoints | Cannot publish G0 or read private control bucket |
| Root/bootstrap | Bucket/user/policy administration | Not passed to simulator/Spark workers |

`MINIO_ACCESS_KEY` and `MINIO_SECRET_KEY` in each worker receive only its own
DP_* identity; root env is present only in the server/bootstrap roles. Workers
depend on successful init jobs. The [shared config contract](runtime_configuration.md)
still applies. Development defaults in YAML are not used by the accepted deployment.

## Networks and acceptance boundaries

Default main Compose publishes **no host ports**. Data services/workers use an
internal network. The optional `docker/compose.admin.yml` adds only a random
loopback S3 inspection port, used by the acceptance runner; no Kafka or MinIO
console publication. This is local infrastructure isolation, not authenticated
multi-user serving governance. Kafka remains plaintext inside that boundary.

Acceptance ran simulator G0 publication and real Spark Delta streaming/checkpoint
retry as scoped users, then resumed after replacement without duplicate IDs in
the defined 3→5 row fixture. Six unauthorized operations returned AccessDenied.
Legacy current object hashes were preserved; Kafka offsets have a focused actual
recreate check. Full workload recovery/source delivery semantics belong to P1.4+
and later phases; exact image digests and large-file/multipart behavior remain P1.5+
compatibility/benchmark work.

Never use `down -v` or Docker prune as a substitute for backup, migration or recovery.
See [evidence](../evidence/P1.3/2026-12-03-persistent-runtime.md).

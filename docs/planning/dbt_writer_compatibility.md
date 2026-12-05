# P1.5c — private Spark Thrift/dbt writer compatibility

This bounded gate validates the selected writer path, not a production financial
model. See [evidence](../evidence/P1.5/2026-12-04-dbt-writer.md) and the
[Vietnamese learning note](../learning/P1.5/2026-12-04-dbt-writer.md).
P1.5 remains PARTIAL until its other mandatory gates pass.

## Reuse and isolation

The runner restarts the existing catalog fixture's PostgreSQL, HMS, MinIO and
administrative Trino. It does not recreate those services or use original/adopted
deployment volumes. The new Spark Thrift service uses the accepted Java-17 Spark
image, while one-off dbt clients use a small additional locked environment built on
that image. Clients are removed after each command; the writer stops on exit.
Each attempt gets a new bucket and HMS schema; all data and diagnostics are retained.

| Surface | Network/access | Purpose |
| --- | --- | --- |
| PG/HMS/MinIO/catalog Trino | Existing catalog fixture networks | Shared metadata, storage and reader |
| Thrift 10000 | Bound only to writer-network IP; no host publication | Internal platform transformation endpoint |
| dbt client | Writer network only | Issue transformations via PyHive/NOSASL |
| Consumer probe | Shares actual Trino network namespace | Both Thrift-interface IPs must reject/time out connection |

NOSASL provides no user authentication. The accepted boundary here is network
isolation; do not expose this writer port to application/BI consumers. It is not a
replacement for Trino authentication. The reader used for interoperability is the
administrative catalog fixture; [P1.5b](trino_authentication.md) separately proves
direct authenticated reader scopes. Superset delegation is still unverified.

Spark's bundled Hive client communicates with HMS 3.1.3; this does not replace the
HMS server or embed its PostgreSQL credentials into the writer. S3A credentials
are written into a mode-0600 temporary Spark properties file inside the container,
not command arguments. The existing fixture storage identity is administrative;
production writer-role least privilege is not added by this compatibility check.

## Model and repeatability

`dbt/models/payments.sql` is an incremental Delta model with `unique_key=id` and
strategy `merge`. It scans the tiny source fixture and keeps the latest revision
per ID before MERGE, eliminating identical replay rows. Initial two rows become
three final IDs after a correction and duplicated new event (five source rows).
The tests require a unique/non-null ID and non-null revision, money and timestamp.

Exact BIGINT maximum and UTC timestamps are read through Spark and Trino after
four successful builds: initial, same-input rerun, update/replay and recovered rerun.
HMS registration is performed by Spark's table creation; there is no manual Trino
registration step for the model. Tests also inspect compiled MERGE/configuration,
expected failure causes and unchanged Delta version following a failed SQL run.

An intentional missing-column flag is only a failure probe. A writer outage must
fail dbt rather than silently succeed; Trino must retain read access. Replacing
the writer container must preserve HMS metadata, table rows and Delta commit.

This fixture assumes revisions order valid business updates and equal-ranked
replays have identical payloads. Conflicting equal revisions, null/source contracts,
deletes, full publication atomicity, concurrent writers and large-table performance
belong to later source/financial-product gates. A successful MERGE may create another
Delta commit on a no-change rerun; idempotence here refers to logical rows.

## Reproduction and pins

`tools/dbt/uv.lock` is independent of the root app/Spark lock. Candidate versions:
dbt-core 1.12.8, dbt-spark 1.11.1, PyHive 0.7.0, thrift 0.22.0, pure-sasl 0.6.2.
`docker/dbt/candidate.json` records the accepted local image/base IDs and build hashes;
the runner rejects drift. Runtime fixture hashes are recorded in each result.
LF attributes keep hash-sensitive sources stable across Windows checkouts.

```powershell
docker build --pull=false -f docker/dbt/Dockerfile -t digital-payments-dbt:p1.5 .
.venv-app/Scripts/python.exe scripts/accept_dbt_writer.py --catalog data/compatibility/p15-catalog-03 --output data/compatibility/p15-dbt-NEXT
.venv-app/Scripts/python.exe -m pytest tests/unit --fail-on-skip -q
```

Use a new output directory; keep the accepted backend directory and named volumes.
All services in that source project must be stopped before running; another active
session is a hard error. Do not print private env, resolved Compose or full logs.
Do not retag an arbitrary image as accepted; a rebuilt image requires explicit
candidate reconciliation and fresh runtime verification before acceptance.

No model API, .env edit, billing or main deployment migration is involved. Complete
resource/version freeze is still open. Next gate: Superset viewer delegation and
effective identity in Trino audit, followed by Django and Google tool/quota gates.

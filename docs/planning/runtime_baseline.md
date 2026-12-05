# P1.1 runtime baseline

Run from the repository root. Python 3.12, uv 0.12.3 and Docker must be available
to the executing process. A sandbox failing to see an interpreter is not proof
that it is missing on the host; verify in the authorized host context first.

## Application environment (PowerShell)

```powershell
$env:UV_PROJECT_ENVIRONMENT = '.venv-app'
uv sync --locked
if ($LASTEXITCODE -ne 0) { throw 'Dependency sync failed' }
& .venv-app/Scripts/python.exe -m pytest tests/unit --fail-on-skip -q -p no:cacheprovider
if ($LASTEXITCODE -ne 0) { throw 'Unit tests failed' }
```

This creates a fresh environment without replacing the user's existing `.venv`.
The default sync includes application dependencies and the `dev` group, but omits
the optional `spark` group. Preserve `uv.lock`; do not use an unlocked upgrade to
repair a machine-specific launcher issue. The environment variable is process-scoped.

## Isolated Spark environment (PowerShell)

```powershell
docker build --progress plain -f docker/spark/Dockerfile -t digital-payments-spark:p1.1 .
if ($LASTEXITCODE -ne 0) { throw 'Spark image build failed' }
docker run --rm --network none --hostname localhost -e SPARK_LOCAL_IP=127.0.0.1 --mount "type=bind,source=$PWD/scripts,target=/checks,readonly" --entrypoint python digital-payments-spark:p1.1 /checks/spark_delta_smoke.py
if ($LASTEXITCODE -ne 0) { throw 'Spark/Delta smoke failed' }
```

The Dockerfile installs Java 17 on Bookworm and runs
`uv sync --locked --no-dev --group spark --no-editable --no-cache` into
`/opt/spark-env`. Spark 3.5.3 and Delta 3.2.0 are exact pins. Maven dependencies are
resolved during build and cached for offline execution. Missing jars fail the build.
The image includes the project package and source; existing Compose source mounts
can still override it through `PYTHONPATH=/app/src` during development.

The smoke script imports required libraries directly and propagates setup/assertion
errors. It checks Python 3.12, Java 17, exact Spark/Delta versions, BIGINT, UTC,
append commits, version-zero reads and transaction history. Tables exist only in a
unique container-local temporary directory. `localhost` and `SPARK_LOCAL_IP` avoid
hostname lookup failure in the network-disabled container.

The build uses the network; the smoke does not. No Compose service is started,
replaced or migrated by these commands, and no Kafka/MinIO data is mounted.
The `p1.1` image tag is a local checkpoint, not the final immutable release matrix.
Python patch, OS packages, Maven transitive dependencies and base-image digests need
the full compatibility/version freeze at P1.5. See the [P1.2 CI runbook](ci_checks.md)
for the separated suites. P1.1 evidence retains historical pre-move test paths.

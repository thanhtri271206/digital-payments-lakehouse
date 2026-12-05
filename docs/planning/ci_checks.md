# P1.2 — Test and CI boundaries

The workflow has three test jobs: `unit` and `spark` run on pushes, pull requests
and manual dispatch; `external-stack` runs only when a manual dispatch explicitly
sets the boolean `external_stack` input. Lint remains a separate job. The workflow
does not configure repository branch protection or dispatch itself.

| Suite | Files | Runtime / boundary |
| --- | --- | --- |
| Unit/contract | `tests/unit/` | Locked app venv; no Spark or external service |
| Required local integration | `tests/integration/` | Locked Java 17 Spark image; container-local Delta tables; network disabled |
| Explicit external | `tests/external/` | Disposable MinIO on a private test network; unique test bucket |

Default `pytest` collects only `tests/unit` through `testpaths`. CI passes the
suite directory explicitly and uses `--fail-on-skip`. Required Spark modules import
dependencies directly: missing PySpark/Delta is a collection error. Setup failures,
assertions and teardown errors propagate. Unexpected skip/xfail reports make an
otherwise successful required run exit 1; collection-only skips also remain nonzero.
No-tests-collected remains a failure. JUnit XML and terminal summaries distinguish
pass/failure/error/skip. An injected skip can therefore appear as skipped in XML
while the overall process deliberately fails.

## Local commands (PowerShell, repository root)

```powershell
$env:UV_PROJECT_ENVIRONMENT = '.venv-app'
uv sync --locked
if ($LASTEXITCODE -ne 0) { throw 'Sync failed' }
& .venv-app/Scripts/python.exe -m pytest tests/unit --fail-on-skip -q --junitxml=reports/unit.xml
if ($LASTEXITCODE -ne 0) { throw 'Unit tests failed' }
```

Build the [P1.1 runtime](runtime_baseline.md) first, or use the existing verified
`digital-payments-spark:p1.1` image when dependencies/source have not changed:

```powershell
New-Item -ItemType Directory -Force reports | Out-Null
docker run --rm --network none --hostname localhost --memory 6g --cpus 2 -e SPARK_LOCAL_IP=127.0.0.1 -e 'PYSPARK_SUBMIT_ARGS=--master local[2] --driver-memory 2g pyspark-shell' --mount "type=bind,source=$PWD/tests,target=/app/tests,readonly" --mount "type=bind,source=$PWD/config,target=/app/config,readonly" --mount "type=bind,source=$PWD/reports,target=/reports" --entrypoint python digital-payments-spark:p1.1 -m pytest tests/integration --fail-on-skip -v -p no:cacheprovider --junitxml=/reports/spark.xml
if ($LASTEXITCODE -ne 0) { throw 'Spark integration failed' }
docker run --rm --network none --hostname localhost --memory 6g --cpus 2 -e SPARK_LOCAL_IP=127.0.0.1 -e 'PYSPARK_SUBMIT_ARGS=--master local[2] --driver-memory 2g pyspark-shell' --mount "type=bind,source=$PWD/tests,target=/app/tests,readonly" --mount "type=bind,source=$PWD/config,target=/app/config,readonly" --mount "type=bind,source=$PWD/scripts,target=/app/scripts,readonly" --mount "type=bind,source=$PWD/reports,target=/reports" --entrypoint python digital-payments-spark:p1.1 scripts/verify_test_failures.py --reports /reports
if ($LASTEXITCODE -ne 0) { throw 'Failure-propagation verification failed' }
```

`verify_test_failures.py` executes the real Bronze schema test in three child
pytest processes with disposable plugins. It injects a fixture setup exception,
replaces the transform with an incorrect result, and requests an unexpected skip.
Every child must exit exactly 1 with the matching JUnit error/failure/skip and
expected cause. The verifier exits 0 only when rejection works; these are negative
checks, not three successful pipeline scenarios. Logs and XML persist under reports.

## External check and reporting

The optional job creates its own network and MinIO container using synthetic test
credentials, polls readiness, then supplies explicit endpoint/access/secret settings
to `tests/external`. That suite creates a UUID bucket, writes and reads IDs 0–2
using S3A/Delta, then deletes only its own bucket. It never expects existing Bronze
rows. Missing configuration/service, assertions or cleanup errors fail the check.
The job removes only its named container/network, including its anonymous `/data`
volume with `docker rm -fv`. No existing Compose stack or source bucket is reset.
This test does not verify Kafka or a full end-to-end ingest run.

Each test job retains `reports/` through `upload-artifact` with `always()`;
failure does not suppress report upload. The required Spark build/run steps have
no `continue-on-error`, error-to-skip wrapper or `|| true`. Lint/format cover the
executable `src`, `tests` and `scripts` directories; archived Markdown examples
are preserved rather than reformatted by the newer Ruff formatter.

The local P1.2 evidence validates the test commands and failure propagation, not
a hosted GitHub Actions run. Exact OS/image/Maven version freezing remains P1.5.
See [evidence](../evidence/P1.2/2026-12-03-ci-checks.md) and
[learning note](../learning/P1.2/2026-12-03-ci-checks.md).

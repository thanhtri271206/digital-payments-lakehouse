# P1.3c — Shared runtime configuration acceptance

- Checked: 2026-12-03, final runtime/source reconciliation at 22:40:08 +07:00.
- Scope: connection precedence, strict/redacted config loading, CLI forwarding and
  Spark-context identity verification. Batch accepted; P1.3 remains PARTIAL.
- Existing dirty work, backups, clone volumes and original data preserved. No
  deployment adoption, account provisioning or unrelated pipeline change.
- Host Python 3.12.10 / existing locked `.venv-app`; local P1.1 Spark image
  (Python 3.12.16 / Spark 3.5.3 / Delta 3.2.0). Current source/config/tests mounted
  read-only rather than testing stale image source. Spark: local[2], driver 2 GiB,
  container 6 GiB / 2 CPUs. No performance benchmark claimed.

## Checks

| Command/check | Expected and observed | Exit / counts |
| --- | --- | --- |
| `.venv-app/Scripts/python.exe -m pytest tests/unit --fail-on-skip -q -p no:cacheprovider --junitxml=.tmp/p1-3-config-unit.xml` | Precedence, empty values, YAML/section/file errors, redaction, CLI topic and root/service env boundary; regressions retained | 0; 81 pass, 0 fail/error/skip; 2.91s |
| Required container Spark regression, exact command below | New actual Hadoop S3A check and stale-context rejection plus prior Bronze/Silver cases | 0; 14 pass, 0 fail/error/skip; 268.94s |
| Disposable MinIO external suite with current source | Non-default test credentials through shared Spark factory; S3A Delta round trip | 0; 1 pass, 0 fail/error/skip; 39.30s |
| Actual simulator CLI with invalid YAML synthetic sentinel | Nonzero and no YAML sentinel in stdout/stderr; ConfigurationError present | Child nonzero; validator 0 |
| `python -m simulator.payment_generator --config config/config.yaml --kafka-topic offline-probe --dry-run --n-tx 2` | Generates two transactions without connecting services | 0 |
| PyYAML workflow inspection + `bash -n` of modified integration step | Required read-only config mount exists, shell syntax valid | 0 |
| Ruff check and format over `src tests scripts` | Passed after targeted import/format corrections | 0 each; 27 files formatted |
| `git diff --check` + original states / final `docker ps` | Whitespace clean; dp-kafka/dp-minio/dp-spark still exited; no running test containers | 0 |
| Final link and archive integrity check | 98 relative links across 10 documents valid; all three JUnit copies hash-identical to actual outputs; counts independently parsed | 0 |

Actual Spark regression command (PowerShell, repository root):

```powershell
docker run --rm --network none --hostname localhost --memory 6g --cpus 2 -e SPARK_LOCAL_IP=127.0.0.1 -e 'PYSPARK_SUBMIT_ARGS=--master local[2] --driver-memory 2g pyspark-shell' --mount "type=bind,source=$PWD/src,target=/app/src,readonly" --mount "type=bind,source=$PWD/config,target=/app/config,readonly" --mount "type=bind,source=$PWD/tests,target=/app/tests,readonly" --mount "type=bind,source=$PWD/.tmp/p1-3-config-reports,target=/reports" --entrypoint python digital-payments-spark:p1.1 -m pytest tests/integration --fail-on-skip -v -p no:cacheprovider --junitxml=/reports/spark.xml
```

The external run used a unique `dp-p13-config-<uuid>` network/container, existing
`pgsty/silo:latest`, explicit synthetic credentials and alias `config-minio`.
It mounted current source/tests read-only, ran `python -m pytest tests/external
--fail-on-skip -v -p no:cacheprovider --junitxml=/reports/external.xml`, then removed
only its own container (including anonymous volume via `rm -fv`) and network.
Fixture created/deleted its own UUID bucket; original buckets/checkpoints untouched.

## New failure/negative evidence

- YAML parse errors previously swallowed by simulator now fail; missing files
  fail instead of silently choosing defaults. Empty YAML is still an empty mapping.
- Explicit blank env/override rejected rather than falling back to YAML/default.
- Invalid YAML exception display and settings repr do not reveal synthetic
  credential sentinel; Spark startup caplog contains neither access nor secret sentinel.
- The real JVM test sets config, env and explicit endpoint overrides; actual
  Hadoop settings equal simulator's resolved values. A second factory call with
  a different endpoint on the same context raises ConfigurationError. Original
  context remains usable (`range(1).count() == 1`); it is not stopped by the guard.
- An initial Ruff import ordering issue and a later single-test formatting issue
  were corrected; final full executable-source checks passed. Unit runs before the
  final root/service-env test had 80 passes; final 81 is not added to that count.

## Artifacts and limitations

- [Unit JUnit](config/unit.xml), [Spark JUnit](config/spark.xml),
  [external JUnit](config/external.xml) copied from actual outputs.
- [Configuration contract](../../planning/runtime_configuration.md) records env/
  YAML/CLI mappings and compatibility changes. No new secret CLI flags or automatic
  dotenv loading. Root bootstrap environment is not an implicit service identity.
- Development defaults are retained; scoped service users/policies, root env
  propagation to init and main deployment adoption remain P1.3 work. Existing
  producer/G0 error behavior and source loss policy remain P1.4; timeline/seed P2.
- Local tests do not constitute a hosted GitHub workflow run. CI was changed only
  to mount config read-only for required integrations under strict file loading.
- Context7: PyYAML `/yaml/pyyaml`; Spark `/apache/spark` requested 3.5.3, closest
  indexed v3.5.7 served. Runtime remains 3.5.3; no dependency upgrade.
- No model/cloud API, billing, credentials disclosure, data migration or volume reset.

[Learning](../../learning/P1.3/2026-12-03-runtime-config.md) ·
[Handoff](../../planning/state/sessions/2026-12-03-p1-3-config.md).

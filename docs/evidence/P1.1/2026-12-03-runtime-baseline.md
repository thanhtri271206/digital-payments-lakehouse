# P1.1 — Runtime verification evidence

- Checked: 2026-12-03; smoke completed before 19:08:38 +07:00 (Asia/Saigon).
- Scope: inspect current state and execute the next roadmap batch, P1.1.
- Directory: `C:\Users\ADMIN\DE-project\digital-payments-lakehouse`.
- Existing dirty source/config/docs/workflows preserved; no commit/reset/migration.
- Host: Windows, Python 3.12.10, uv 0.12.3, Java 17.0.20.1,
  Docker client/server 29.7.2. Fresh app environment: `.venv-app`.
- New image: `digital-payments-spark:p1.1`, Python 3.12.16, Java 17.0.21.1,
  Spark 3.5.3, Delta 3.2.0, pytest 9.1.1. Build config ID:
  `sha256:5b03d2e153a27aea4552333d0abccc57e745cdf30347e66f9025de85ece34d7c`.
- Resolved Python Bookworm base:
  `sha256:44cf1793efa7c7a476bb0f2cff81443f4a072c90c1cb127e2924933daa3e8c64`;
  uv base: `sha256:2d890623d310b57771ce840f0da5eed5fc6d657da05ffaa45d82797b53fa3abc`.
  These identify this build, not the final P1.5 matrix.
- Input: two synthetic local rows, amounts `9223372036854775807` and `0`,
  timestamp `2026-12-03T00:00:00Z`, unique `p1-1-delta-*` temp directory.
  No existing run/checkpoint identity or external dataset used.

## Checks

| Command/check | Expected | Observed | Exit / counts | Class |
| --- | --- | --- | --- | --- |
| `.venv/Scripts/python.exe --version` in sandbox | Probe interpreter visibility | Could not access recorded base Python; uv/python/docker absent from sandbox PATH | Nonzero; tests not started | Restricted-context diagnosis |
| Same launcher in authorized host; `uv --version`; `py --list-paths`; `docker version` | Find actual installations | Python 3.12.10, uv 0.12.3, Docker 29.7.2 | 0 | Host runtime |
| `uv sync --locked` before metadata change, then `.venv/Scripts/python.exe -m pytest tests/test_simulator.py tests/test_silver_contract.py -v -p no:cacheprovider` | Reproduce unit baseline | 50 passed in 1.86s | 0; 50 pass / 0 fail / 0 skip | Existing host venv |
| `uv lock` after Spark group added | Retain existing versions; add Spark graph | 31 packages resolved; 6 added; existing versions retained | 0 | Lock resolution |
| `$env:UV_PROJECT_ENVIRONMENT = '.venv-app'; uv sync --locked` | Fresh app environment | Created venv with Python 3.12.10; installed 25 packages | 0 | Fresh environment |
| `.venv-app/Scripts/python.exe -m pytest tests/test_simulator.py tests/test_silver_contract.py -q -p no:cacheprovider` | Unit/contract pass in fresh venv | 50 passed in 1.28s | 0; 50 pass / 0 fail / 0 skip | Fresh host runtime |
| stdin Python assertion `importlib.util.find_spec('pyspark') is None` | App excludes Spark | Assertion passed | 0 | Isolation |
| `.venv-app/Scripts/ruff.exe check scripts/spark_delta_smoke.py` and `format --check` | Clean lint/format | Passed after formatting correction | 0 each | Static |
| `docker build --progress plain -f docker/spark/Dockerfile -t digital-payments-spark:p1.1 .` | Locked Spark env, Java 17, cached jars | Build succeeded; 28 Python packages, 17 Maven artifacts | 0 | Build |
| Offline smoke on `docker-spark:latest`, with localhost settings | Reject Java 21 | `AssertionError: 21.0.13.1` | Container 1; wrapper 0 (failure expected) | Negative assertion |
| Offline smoke on new image, exact command below | Delta write/read, UTC/BIGINT, history/pinned read | PASS JSON below | 0; one smoke pass, no skips | Spark/Delta runtime |
| `git diff --check` for batch changes | No whitespace errors | Passed; LF/CRLF conversion notices only | 0 | Diff review |
| Final stdin Python document/TOML check; `uv lock --check --offline`; Ruff check/format | Valid links and current lock, clean script | 82 relative links across 10 documents valid; TOML parsed; 31 locked packages; lint/format passed | 0 | Documentation/static |

The two 50-test runs execute the same suite; do not sum them or add historical counts.

Exact successful smoke command, PowerShell from repository root:

```powershell
docker run --rm --network none --hostname localhost -e SPARK_LOCAL_IP=127.0.0.1 --mount "type=bind,source=$PWD/scripts,target=/checks,readonly" --entrypoint python digital-payments-spark:p1.1 /checks/spark_delta_smoke.py
```

Observed stdout:

```json
{"status": "PASS", "python": "3.12.16", "java": "17.0.21.1", "spark": "3.5.3", "delta": "3.2.0", "checks": ["BIGINT", "UTC", "append", "versionAsOf", "history"]}
```

## Failure and recovery evidence

- Startup helper blocked by PowerShell execution policy; direct read-only probes
  used. No system execution-policy or PATH change.
- Host probes proved missing-Python diagnosis was sandbox visibility; no Python
  installation needed. Original venv preserved; fresh app venv created separately.
- First legacy offline smoke omitted localhost settings; exit 1 with
  `UnknownHostException` / `JAVA_GATEWAY_EXITED`. This did not test Java assertion.
  Repeat with localhost reached and failed Java assertion, exit 1 as expected.
- One Python `-c` isolation probe failed due to Windows quoting; stdin equivalent
  passed. A later shell exit 0 did not make the failed Python probe a pass.
- First Ruff format check exited 1. Corrected the two differences; lint/format
  reruns passed. Initial invalid document patch was rejected atomically, then corrected.

## Findings and limits

- Existing Python package versions retained; optional Spark graph added.
- Docker emitted inherited undefined `$PYTHONPATH` warning. `/app/src` is set;
  build/smoke passed. Final image digest/OS patch/Maven freezing remains P1.5.
- Native Hadoop fallback, random MAC (network disabled) and Spark plan-truncation
  warnings appeared; assertions and final exit succeeded.
- No Kafka/MinIO service started, container replaced, source/checkpoint mounted,
  secret printed or model/cloud API called.
- Full Bronze/Silver regression, source outage/replay, persistence, required CI
  failure-injection and serving interoperability remain unverified.
- Context7: uv `/astral-sh/uv`, Docker `/docker/docs`, Delta `/delta-io/delta`.
  Delta docs requested 3.2.0; closest indexed v3.2.1 served. Runtime stays 3.2.0.

## Progress consequence

P1.1 DONE: Python available, fresh locked app venv, separate locked Spark env,
Java 17 verified inside Spark, unit suite and smoke pass. Phase P1 PARTIAL;
P1.2 next. No later milestone acceptance implied.

- [Phase](../../planning/phases/phase_01_foundation.md)
- [Learning](../../learning/P1.1/2026-12-03-runtime-baseline.md)
- [Handoff](../../planning/state/sessions/2026-12-03-p1-1-runtime.md)
- [Runbook](../../planning/runtime_baseline.md)

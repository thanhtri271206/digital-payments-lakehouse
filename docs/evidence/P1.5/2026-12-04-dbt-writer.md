# P1.5c — Spark Thrift/dbt incremental writer evidence

- Final acceptance: 2026-12-04 01:04:41–01:09:28 Asia/Saigon
  (2026-12-03 18:04:41–18:09:28 UTC).
- Working directory: repository root; host Python 3.12.10, Docker 29.7.2 and Compose
  5.3.1 baseline. Spark 3.5.3/Delta 3.2.0/Java 17 image ID checked explicitly.
- dbt runtime: core 1.12.8, spark adapter 1.11.1, PyHive 0.7.0, thrift 0.22.0,
  pure-sasl 0.6.2. Independent [lock](../../../tools/dbt/uv.lock) and
  [candidate](../../../docker/dbt/candidate.json); all runtime/build hashes retained.
- Existing backend: `dp-catalog-f9b7a7d6` PG/HMS/MinIO/administrative Trino reused.
- Final writer: `dp-dbt-8a708aad`; namespace `p15_dbt_8a708aad`, bucket
  `p15-dbt-8a708aad`. Private output `data/compatibility/p15-dbt-02`.
- All mutations confined to a new synthetic schema/bucket. Original/adopted deployment,
  original fixture payments rows and existing checkpoints preserved.

## Checks and outcomes

| Command/check | Expected | Observed | Exit/class |
| --- | --- | --- | --- |
| `uv lock --project tools/dbt --python .venv-app/Scripts/python.exe` | Separate exact dbt environment | 67 resolved packages; no root lock mutation | 0/build preparation |
| `docker build --pull=false -f docker/dbt/Dockerfile -t digital-payments-dbt:p1.5 .` | Build on accepted Spark image | Built; dependency sync from lock passed | 0/build |
| `.venv-app/Scripts/python.exe scripts/accept_dbt_writer.py --catalog data/compatibility/p15-catalog-03 --output data/compatibility/p15-dbt-02` | Complete real writer/reader/recovery suite | 32 assertions PASS, four successful builds | 0/Docker integration |
| Four `dbt build` phases | Each one model success + five tests pass, no skips/warnings | All four artifacts matched; 24 successful node executions | 0 each/runtime |
| Same-input rerun | Exact same two logical rows | Spark and Trino agree; Delta v0→v1 | PASS/runtime |
| Correction and identical replay | Five source rows/three IDs → three target rows | ID2 revision2 amount0; ID3 only once | PASS/runtime |
| Config/compiled SQL | Incremental/merge/id/delta; MERGE on repeat builds | Manifest and run SQL matched | PASS/artifact + runtime |
| Wrong SQL column | Specific unresolved-column error, no changed Delta commit | dbt exit1; target v2/rows unchanged | Expected failure/runtime |
| Stop writer + `dbt run` | Transport connection failure | dbt exit2; TTransportException/DNS resolution failure | Expected failure/runtime |
| Read during writer outage | Serving reader retains data | Trino COUNT=3 | PASS/runtime |
| Force-recreate writer | New container, preserved metadata/rows/commit | ID changed; target v2 intact before rerun | PASS/runtime |
| Recovered build | No duplicate rows, same exact BIGINT/UTC | Three rows, v3 | PASS/runtime |
| Consumer isolation | No host port; both writer IPs inaccessible to Trino network namespace | Both connection probes false | PASS/runtime |
| Negative preflight: deliberately mismatched candidate image ID and changed Dockerfile bytes | Reject both before starting services | Both exited1 with the specific drift error; original bytes restored | PASS/two actual CLI controls |
| `.venv-app/Scripts/python.exe -m pytest tests/unit --fail-on-skip -q --junitxml=docs/evidence/P1.5/dbt/unit.xml` | No fail/error/skip | 119 passed in 2.18s | 0/unit/contract |
| Ruff check/format over `src scripts tests` | No findings | All checks passed; 43 files formatted | 0/static |

Unit suite includes nine new artifact-validator cases plus the 110 previous cases.
The four dbt builds and 32 integration assertions are separate measures; do not add
them to unit totals. A no-change MERGE still created a new Delta commit; logical row
idempotence, not physical no-op execution, is the accepted behavior.

Final rows (UTC, integer minor units):

| id | revision | amount_minor | event_time |
| --- | --- | --- | --- |
| 1 | 1 | 9223372036854775807 | 2026-12-04 00:00:00 |
| 2 | 2 | 0 | 2026-12-04 02:00:00 |
| 3 | 1 | 100 | 2026-12-04 03:00:00 |

[Final result](dbt/attempt-02.json), [earlier result](dbt/attempt-01.json),
[negative preflight](dbt/preflight-negative.json),
[JUnit](dbt/unit.xml), [source hashes](dbt/source-manifest.json),
[closing verification](dbt/validation.json), [changed files](dbt/files-changed.txt).
Generated credentials, profiles/env containing credentials and full logs remain private.

## Iterations, failure and recovery

Attempt 01 (`dp-dbt-48fd5fce`, 00:58:33–01:03:12 Asia/Saigon) passed 17 initial
assertions and all four builds. Its original runner/client source is retained privately.
Review added candidate drift guards, manifest/compiled-MERGE checks, source row counts,
resource-specific dbt status validation and specific failure-cause checks. Attempt 02
ran the final source and passed all 32 assertions; earlier counts are not combined.
The deliberately failed SQL/outage commands are retained as expected failures, not
hidden/skipped. No real setup/integration failure occurred in these two attempts.
A host metadata read without authorized visibility could not find the interpreter;
that read was repeated successfully with host visibility, not classified as a test pass.
Final review separately exercised both drift guards via
`.venv-app/Scripts/python.exe data/compatibility/check-p15-dbt-drift.py` (exit0).
The two child CLI invocations each exited1 before startup; source bytes were restored
in finally and checked against the runtime hashes. These two controls are separate
from the final 32 integration assertions. Private negative output directories are
`data/compatibility/p15-dbt-negative-image-drift` and `-build-drift`.

Both attempts stopped their writer and the four catalog services; one-off dbt/probe
containers used `--rm`. Named fixture data, metadata and private diagnostics retained.
No Docker prune, checkpoint reset, model API request, .env edit or billing action.

## Scope limits and progress

The isolated writer is NOSASL with tested network isolation, not authenticated consumer
access. Administrative Trino validates shared Delta/HMS metadata; this is not Superset
delegation evidence. The storage account is the existing administrative fixture account.
Source conflicts with equal-ranked revisions, concurrent writers, mid-commit crash,
publication atomicity, large-table performance and full-stack resource envelope remain
separate gates. No claim of universal future error prevention or production financial
correctness follows from this compatibility fixture.

P1.5c writer subgate accepted locally. P1.5/P1 remain PARTIAL; next is Superset viewer
delegation/audit, then Django auth, Google free model/tool/quota and full freeze.
See [runbook](../../planning/dbt_writer_compatibility.md),
[learning](../../learning/P1.5/2026-12-04-dbt-writer.md) and
[handoff](../../planning/state/sessions/2026-12-04-p1-5-dbt-writer.md).

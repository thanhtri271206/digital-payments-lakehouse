# P1 — Restore the runtime and validate the stack

[Roadmap and progress](../implementation_roadmap.md) · [Stack and rules](../stack_and_rules.md)

- **Status:** PARTIAL — P1.1–P1.4 accepted locally; stack compatibility gate P1.5 remains.
- **Dependency:** P0. All work preserves existing data and checkpoints before changing mounts or identities.
- **Previous gate mapping:** M0.
- **Relative effort:** Medium/Large; integration uncertainty is high.
- **Learn first:** Dependency isolation, container persistence, authenticated delegation, source offsets and delivery acknowledgements.

Read milestones in ID order unless a dependency is explicitly stated otherwise.
P1.1–P1.4 were accepted locally on 2026-12-03; P1.5 remains unfinished. Hosted GitHub execution is not claimed.

## P1.1 — Restore Python and reproducible dependencies

- **Status:** DONE.
- **Current evidence:** [2026-12-03 runtime batch](../../evidence/P1.1/2026-12-03-runtime-baseline.md): host Python 3.12.10 is available outside the restricted sandbox; fresh `.venv-app` from the lockfile passed 50 unit/contract tests (0 failed/skipped). Isolated Spark image passed offline Delta smoke with Python 3.12.16, Java 17.0.21.1, Spark 3.5.3 and Delta 3.2.0. Legacy Java 21 image failed the runtime assertion as expected. See [runbook](../runtime_baseline.md).
- **Objective:** Obtain a runnable, reproducible baseline before claiming any regression result.
- **Deliverables:** Installed compatible Python 3.12; recreated venv from the lockfile; isolated application/Spark dependencies; verified Java 17 for Spark; a runtime/version report.
- **Validation / Definition of Done:** Run unit tests and a Spark/Delta smoke test. A copied or broken venv is not accepted. Preserve user data; the blocker is not a request to change unrelated system software.

## P1.2 — Make required CI checks meaningful

- **Status:** DONE (implemented and locally verified; hosted workflow not dispatched).
- **Current evidence:** [P1.2 evidence](../../evidence/P1.2/2026-12-03-ci-checks.md): separate unit, required local Spark/Delta and opt-in external jobs; required imports/setup/assertions fail directly; skip guard; JUnit retained. Fresh local results: 50 unit/contract + 13 Spark + 1 disposable MinIO tests passed, zero skips. Actual Bronze setup/assertion/skip injections each exited 1 with the expected JUnit category/cause. Workflow structure and 14 shell steps validated locally. See [CI runbook](../ci_checks.md).
- **Objective:** Separate optional external-service checks from required integration evidence.
- **Deliverables:** Unit/contract job; required local Spark/Delta integration job; explicit external-stack job; pass/fail/skip reporting; no blanket exception-to-skip in required fixtures.
- **Validation / Definition of Done:** Deliberately break required setup and an assertion: each must fail its job. A successful host-only pytest run cannot satisfy Spark acceptance.

## P1.3 — Persist state and unify configuration

- **Status:** DONE (local acceptance).
- **Current evidence:** [Final P1.3 acceptance](../../evidence/P1.3/2026-12-03-persistent-runtime.md): accepted clone volumes adopted by main persistent Compose, explicit log path/cluster ID, healthchecks, scoped bootstrap/simulator/Spark credentials, internal/admin boundaries. Actual simulator G0 and Spark 3→5-row checkpoint continuation passed; 3 services replaced, 173 legacy object hashes retained, six denied operations, focused Kafka offset equality (57 partitions including internal topics). 85 unit tests passed. Original sources/backup retained. Deployment stopped after acceptance.
- **Objective:** Survive container replacement and remove contradictory environment/config behavior.
- **P1.3b accepted locally:** [Restored service recreation](../../evidence/P1.3/2026-12-03-service-recreate.md): separate recovery Compose uses verified archives and new external named volumes; both service containers replaced; 172 legacy objects (including 10 checkpoint objects) retained matching content hashes, 6 legacy partition offsets preserved and Kafka marker recovered. 56 unit tests passed. Sources preserved. Config precedence, bootstrap/service credentials and adoption into main deployment remain; milestone stays PARTIAL.
- **Deliverables:** Backed-up current data; named volumes for persistent services; health checks; CLI > environment > config precedence; bootstrap and service-specific credentials; internal/admin network boundaries.
- **P1.3c accepted locally:** [Shared configuration](../../evidence/P1.3/2026-12-03-runtime-config.md): simulator and Spark share explicit > env > YAML > default; CLI topic no longer masks config; missing/invalid files and blank settings fail with redacted diagnostics. Actual Hadoop S3A and stale-context checks passed. Fresh results: 81 unit, 14 Spark integration and 1 disposable MinIO tests passed, zero skips. Remaining: bootstrap/service credentials and persistent main-layout adoption; P1.3 stays PARTIAL.
- **Validation / Definition of Done:** Recreate containers and verify data/checkpoints; use non-default credentials across init, simulator and Spark. Never replace existing mounts with empty volumes without an explicit migration/restore step.
- **Final reconciliation:** P1.3a–c bullets above preserve their historical checkpoint scope/status; outstanding foundation items there are completed by the final acceptance. New-stack compatibility/version freeze and broader source reliability remain P1.5/P1.4, not part of this DONE claim.

## P1.4 — Fail visibly on source loss and partial delivery

- **Status:** DONE (local acceptance).
- **Current evidence:** [P1.4 evidence](../../evidence/P1.4/2026-12-03-source-reliability.md): strict Kafka loss option, callback/flush/count accounting, bounded queue retry and explicit outbox replay, required G0 failure. 105 unit tests passed; actual disposable broker outage/restart/replay and Spark checkpoint missing-offset rejection passed; actual MinIO rejection produced nonzero simulator CLI with redacted diagnostic. No production data or checkpoint deleted. Replay/retention and ambiguity limits documented.
- **Objective:** Replace misleading success with observable failure and recoverable replay.
- **Deliverables:** Strict Kafka loss handling; producer checks delivery errors, flush remainder and delivered count; required G0 publication errors fail the run; bounded retry/replay behavior.
- **Validation / Definition of Done:** Exercise broker outage, partial callbacks, flush timeout, export failure and missing offsets. Document that recovery depends on retained source/Bronze data; do not promise recovery of already-lost unpersisted data.

## P1.5 — Prove compatibility and freeze versions

- **Status:** PARTIAL.
- **P1.5c writer:** [Spark Thrift/dbt evidence](../../evidence/P1.5/2026-12-04-dbt-writer.md): dbt-core 1.12.8/adapter 1.11.1 through private Spark 3.5.3 Thrift, Delta incremental MERGE registered in HMS/read by Trino, exact BIGINT/UTC, same-input retry, correction/replay, specific SQL/transport failures, unchanged failed-run commit and writer container replacement. Final 32 runtime assertions, four builds each with model + five tests, 119 unit passes, no skips. Four catalog containers reused; services stopped; original/adopted data unchanged. NOSASL network isolation is not viewer authentication. Full P1.5 remains PARTIAL. [Runbook](../dbt_writer_compatibility.md).
- **P1.5b authenticated reader:** [Direct Trino scope/audit evidence](../../evidence/P1.5/2026-12-04-trino-auth.md): HTTPS/password authentication on Trino 484, two engine row scopes, read-only/system-catalog denials, rejected impersonation and seven correlated completed-query identities; 23 Docker checks and 110 unit tests passed without skips. Fixture services stopped, original/adopted deployment untouched. This is direct principal evidence; Superset viewer delegation remains unverified. [Runbook](../trino_authentication.md).
- **P1.5a historical evidence:** [Catalog slice](../../evidence/P1.5/2026-12-04-catalog.md) accepted: isolated HMS 3.1.3/PostgreSQL 16.16/Trino 484 read exact Spark Delta BIGINT/UTC values after append; metadata/readback and healthy Trino confirmed after LF correction/restart. Candidate digests/source hashes and a bounded resource sample recorded; 105 baseline unit tests passed. That fixture was administrative/unauthenticated; P1.5b adds the direct principal gate and P1.5c the writer gate. Superset delegation, Django auth, model/quota and full matrix/resource freeze remain unverified. Google key presence confirmed privately; no API call made.
- **Objective:** Validate the chosen stack using minimal fixtures before expanding the platform.
- **Deliverables:** HMS/PostgreSQL/Trino; Spark Thrift plus one dbt model; Superset delegation; Django auth skeleton; a synthetic Google API tool cycle; exact version/image matrix and resource measurements.
- **Validation / Definition of Done:** Read Spark-written Delta BIGINT/UTC values correctly after a commit; enforce different scopes for two authenticated principals; prove viewer identity in Trino audit; rerun dbt without duplicates; verify a free model and active quota without changing billing. If the gate fails, stop dependent work and repair pins/configuration rather than silently swapping architecture.

## Phase exit gate

Fresh tests run; required integration checks fail honestly; the pinned stack works together within the local budget; no silent delivery or persistence assumptions remain.

For every milestone, capture the shared evidence bundle defined in the stack/rules
file and update this phase plus the roadmap index. Do not mark the whole phase DONE
while a mandatory milestone is BLOCKED, PARTIAL or IMPLEMENTED_UNVERIFIED.

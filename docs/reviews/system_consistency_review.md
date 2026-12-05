# System Consistency Review

Review date: 2026-12-02. Scope: repository files, not the user's operating system.
Baseline: SRS v4 review, architecture plan, simulator, Bronze/Silver jobs, tests,
Compose/Dockerfile, config, dependency metadata, CI and milestone handoffs.

## 1. Outcome and evidence boundary

There are real mismatches. Documentation corrections and the missing synthetic-data
contract were addressed in this review. Runtime defects/limitations below are recorded
for remediation; this review did not change pipeline logic, recreate environments,
restart containers, migrate existing data or use any model/cloud API.

The planned v4 components are not expected to already exist. Missing Trino/BI/agent/
governance code is an implementation gap, not proof that those features are broken.
Historical milestone test results remain historical evidence.

Fresh pytest attempt:

```text
.venv/Scripts/python.exe -m pytest -q -rs -p no:cacheprovider
No Python at '"C:\Users\ADMIN\AppData\Local\Programs\Python\Python312\python.exe'
exit code: 1, before test collection
```

The checked .venv/pyvenv.cfg points at that missing interpreter. No tests passed or
failed in this session because collection never started. The venv is a local artifact,
not a portable project dependency. Repair requires an installed compatible interpreter
and recreating the environment from the lockfile; do not commit or copy a venv as a fix.

### Runtime follow-up — 2026-12-03, P1.1

The earlier error is preserved above as observed historical evidence. Authorized
host execution now confirms Python 3.12.10 is installed at the recorded path and
the original venv launches; the restricted sandbox could not access it. A new
`.venv-app` synchronized from `uv.lock` passed 50 unit/contract tests. A separate
locked Spark image with Java 17 passed the offline Delta smoke. ENV-01 is resolved
for this authorized execution context. This does not certify the full pipeline.
BUILD-01 is partially addressed by locked Python dependencies and explicit Java 17;
the complete image digest/patch and interoperability freeze remains P1.5.
See [P1.1 evidence](../evidence/P1.1/2026-12-03-runtime-baseline.md).

### CI follow-up — 2026-12-03, P1.2

CI-01 is resolved in implementation and local acceptance: separate unit/Spark/
opt-in external jobs, direct required imports, no exception-to-skip in fixtures,
strict skip rejection and JUnit artifacts. Fresh local checks passed 50 unit,
13 Spark integration and one disposable MinIO test, zero skips. Setup/assertion/
skip injections each returned exit 1 for the intended reason. Hosted workflow
execution and repository branch protection were not exercised or configured.
See [P1.2 evidence](../evidence/P1.2/2026-12-03-ci-checks.md).

## 2. Findings

P1.4 follow-up (2026-12-03): REL-01/REL-02 resolved locally with strict source loss,
delivery/flush acknowledgement accounting, required G0 failure and bounded explicit
replay. Actual isolated broker outage/recovery and Spark missing-offset failure,
actual MinIO rejection plus 105 unit tests passed. Limits: ambiguous delivery can
duplicate on fresh-producer replay; no retained source/artifact means no recovery.
See [P1.4 evidence](../evidence/P1.4/2026-12-03-source-reliability.md).

Final P1.3 follow-up (2026-12-03): main persistent Compose adopted verified restored
volumes, separated root/bootstrap and worker identities, and passed actual
recreate/checkpoint/permission checks with non-default credentials. REL-03 and
CFG-01 are resolved for this local foundation. SEC-01 remains broader: internal
network/loopback inspection and scoped worker credentials are implemented, while
authenticated serving, full adversarial security and wider governance remain later gates.
See [final evidence](../evidence/P1.3/2026-12-03-persistent-runtime.md).

Historical P1.3c checkpoint (superseded by final P1.3 acceptance above): simulator and Spark now share connection precedence
and strict/redacted config loading; actual JVM identity checks and 81 unit / 14
Spark / 1 disposable MinIO tests passed. CFG-01 is partially remediated; bootstrap
root injection, scoped service identities and main-deployment adoption remain.
OPS-01's swallowed-YAML failure is fixed; its unrelated default app runner gap remains.
See [P1.3c evidence](../evidence/P1.3/2026-12-03-runtime-config.md).

Severity is scoped to this portfolio's requirements. Blocker means a specific required
verification cannot proceed, not that the entire design is infeasible.

| ID | Severity | Finding and concrete evidence | Impact / remediation | Status |
| --- | --- | --- | --- | --- |
| ENV-01 | Previously blocked runtime verification | Historical restricted-sandbox probe failed before collection; authorized host probe on 2026-12-03 found Python 3.12.10 and launched the original venv | Fresh locked app venv and Java 17 Spark/Delta smoke verified in P1.1; use the authorized host context rather than interpreting restricted visibility as a missing installation | RESOLVED for P1.1; historical failed attempt retained |
| DOC-01 | High | SRS history described Spark watermark dedup, whereas deduplicate_payment_events.py implements a custom PREPARED/COMPLETED Delta journal; source-lateness gate is additional to an event-time watermark | Document the exact mechanism and its boundary; keep native state-store/scale work open. SRS and data catalog now distinguish these. | DOCUMENTATION FIXED; native-state gate remains open |
| DOC-02 | High | Previous source sketches lacked partner/currency/movement/version metadata needed for scoped financial matching; user_private and account relationships were not specified | Added a complete proposed input contract, lineage and role separation. Payment v1 fields are preserved; unimplemented financial sources use explicit richer proposed schemas. | DESIGN GAP ADDRESSED, implementation pending |
| DOC-03 | Medium | Logical table names differed from physical paths; routing journal/staging were absent from original inventory; four milestone links used machine-specific file URIs | Added logical/physical mapping and portable relative links; do not rename storage/checkpoints just to match a diagram. | FIXED in data catalog/SRS/milestone links |
| DOC-04 | Medium | Older milestone handoffs say continuation is authorized while current SRS says design first | Added historical-status notices to the milestone plan/handoff and linked current baseline; preserved original evidence. | FIXED |
| REL-01 | Previously high | Historical Kafka reader silently tolerated possible offset loss | P1.4 explicitly enables failOnDataLoss and real checkpoint resume rejected missing probe records | RESOLVED locally in P1.4 |
| REL-02 | Previously high | Historical callback/flush errors and required G0 upload could return misleading success | P1.4 counts acknowledgements/errors/remainder, bounds retries, fails required G0 and supports retained-envelope replay; unit and live failure evidence accepted | RESOLVED locally in P1.4; replay ambiguity/retention limits explicit |
| REL-03 | Previously high | Historical main Compose lacked explicit persistent data mounts; actual Kafka data lived in writable /tmp | P1.3 backed up/restored sources, adopted external named volumes into main Compose and accepted recreate/checkpoint continuation; original sources retained | RESOLVED locally in P1.3 |
| SEC-01 | High before multi-user demo | Main runtime now has scoped worker credentials/internal networking; legacy/default ad-hoc config remains development-only and Kafka internal traffic remains plaintext | P1.3 accepted root/worker separation and six storage denials; full authenticated serving and adversarial governance remain later gates | FOUNDATION IMPLEMENTED; broader security/governance OPEN |
| SIM-01 | High for reproducible evaluation | generate_batch/generate_transaction default to datetime.now; G0 created_at always uses wall clock. Same-seed test only checks IDs/types/amounts, not times/full contents | Same seed does not reproduce the full timeline or artifacts. Require fixed base_time + generator/config version; exclude operational generated_at from digest; compare business timestamps and full normalized artifacts. | OPEN runtime/test gap |
| SIM-02 | High for temporal correctness | OOO swaps ingestion times so the later event can be received before its event_time; LATE_SHORT/LONG rewrite business event_time instead of delaying delivery | Simulated causal timestamps can be invalid; G0 initiated_at disagrees with emitted INITIATED time in delayed cases. Preserve event time and delay arrival; isolate clock-skew scenarios and define their quarantine policy. | OPEN runtime/test gap |
| SIM-03 | Medium/High for SLO evidence | _publish_to_kafka sends all events immediately; simulated initiation spacing is 100–300 ms per transaction, not 5 actual events/s | Synthetic timestamps are not emission pacing. Separate historical/accelerated and live modes. Five events/s split across five partners is below volume gates; add concentrated/burst fixtures and report workload units. | OPEN runtime gap; clarified in catalog |
| SIM-04 | Medium | Pools are fixed at 200 users/30 merchants; simulator.scenario, default_seed CLI behavior and configured baseline/burst rates are not fully consumed. EXPIRED enum exists but terminal generator never selects it | Do not advertise 100K users/5K merchants or complete lifecycle coverage from the current generator. Add validated profiles/scenario selection and explicit expiry/refund/cutoff fixtures. | OPEN implementation gap |
| CFG-01 | Previously medium | Historical simulator/worker/init credential inconsistency | Shared precedence plus explicit bootstrap root injection, separate simulator/Spark env identities and actual non-default credential tests accepted across recreate | RESOLVED locally in P1.3 |
| CI-01 | Previously high acceptance-evidence risk | Historical host-only CI and Bronze exception-to-skip paths could hide missing runtime or incorrect assertions | P1.2 separates suites/jobs, uses direct imports and strict skip guard; JUnit and actual setup/assertion failure propagation verified locally | RESOLVED locally; hosted workflow not dispatched |
| BUILD-01 | Medium | Dockerfile pins Spark/Delta but pip-installs other dependencies without uv.lock; base python:3.12-slim/default-jre and service :latest tags can drift | Host/container environments can diverge; Java 17 comment is not a verified Java version pin. Pin and record compatible runtime/image/dependency versions after M0, then build from a repeatable lock. | OPEN reproducibility gap |
| OPS-01 | Medium | Historical swallowed YAML errors fixed in P1.3c; default application CLI remains a placeholder | Strict startup and module commands documented; default app runner is still not an E2E runner | README/config validation FIXED; application runner gap OPEN |

### Evidence anchors

- [Kafka loss option and Spark factory](../../src/digital_payments_lakehouse/bronze/ingest_payment_events.py)
- [Simulator timestamps, transport and config handling](../../src/simulator/payment_generator.py)
- [Actual routing journal and single-writer requirement](../../src/digital_payments_lakehouse/silver/deduplicate_payment_events.py)
- [Current storage and service configuration](../../docker/docker-compose.yml)
- [Current host dependency metadata](../../pyproject.toml), [container build](../../docker/spark/Dockerfile)
- [CI](../../.github/workflows/ci.yml), [Bronze tests](../../tests/integration/test_bronze_ingestion.py)

## 3. Expected v4 gaps, not accidental mismatches

Not yet implemented: source masters/ledger/files, current-state lifecycle/STUCK and
Gold, financial manifests, dbt/Airflow, authenticated serving/BI, engine policies,
Steward workflow, physical privacy lifecycle, context indexing, model tools and evaluation.
The M0–M8 roadmap explicitly accounts for them. Avoid marking them complete based on
diagrams, schemas, seeded audit rows or a mocked model.

Current Silver validation is row-level quarantine, not complete batch schema-evolution
enforcement or all physical Delta CHECK constraints. Correction currently fixes event
history and acknowledges late deliveries, not future current-state/Gold projections.
Those limitations are retained in the SRS and milestone gate requirements.

## 4. Documentation/data-model resolutions

The [synthetic data catalog](../data/synthetic_data_catalog.md) now defines:

1. Eleven generated source datasets with explicit types, grains, keys and cardinalities.
2. One generation manifest and three isolated truth datasets.
3. Deliberate principal/scope/policy/metric/evaluation seeds.
4. Pipeline-derived outputs and their producer; these are not independent fake datasets.
5. Capture/refund financial movements, balanced ledger legs and gross-vs-net comparison.
6. File-version manifests and the distinction between corrections and redelivery.
7. Stable public user_id versus private source_subject_id, avoiding an accidental key migration.
8. Explicit simulated CDC envelope versus actual connector implementation claims.

No production-style source database is mandatory just to express these logical inputs.
The design avoids unnecessary banks/regions/products/orders tables that have no payments
requirement, and avoids accidentally importing the course's retail schema/rubric.

## 5. Recommended remediation order

1. Restore the local runtime and obtain a fresh baseline test/skip report. Preserve
   previous results as history rather than overwriting them with unverified success.
2. At M0, resolve required integration CI, persistent storage and config precedence,
   strict Kafka loss handling and visible producer/G0 export failures.
3. Correct simulator time/determinism/pacing behavior before generating the new evaluation
   corpus. Test fixed-clock artifacts, late/OOO causality, actual delivery failures and
   concentrated partner-volume scenarios.
4. Implement the generated source catalog incrementally: masters/accounts/privacy first,
   then ledger/external files/manifests, then documents and hidden evaluation truth.
5. Proceed through existing M0–M8 gates; verify scoped serving and model egress early.

## 6. Verification and limitations

- Static cross-file review completed. Runtime defects above are based on specific code
  paths; network transport/container behavior was not reproduced in this session.
- Pytest attempted once; blocked before collection by the broken venv base interpreter.
- Documentation check completed: 13 Markdown files checked, zero missing relative
  targets; git diff --check passed. Catalog contains eleven source schema sections;
  the findings table contains seventeen entries. These are document checks, not tests
  of generator execution, SQL schemas or runtime behavior.
- No environment repair, package installation, container restart, data deletion or paid
  service action was attempted. Existing uncommitted user files were preserved.
- Spark Context7 served v3.5.7 as the closest indexed documentation to runtime 3.5.3.
  Its watermark is based on maximum observed event time, and failOnDataLoss controls
  whether missing offsets fail the query; neither proves the current custom journal is
  native Spark state. [Spark Kafka source](https://github.com/apache/spark/blob/v3.5.7/docs/structured-streaming-kafka-integration.md),
  [watermark semantics](https://github.com/apache/spark/blob/v3.5.7/docs/structured-streaming-programming-guide.md).
- Producer delivery callbacks and flush status must be checked by the caller.
  [Confluent Producer API](https://docs.confluent.io/platform/current/clients/confluent-kafka-python/html/index.html#confluent_kafka.Producer.flush).

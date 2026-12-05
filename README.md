# Governed Digital Payments Lakehouse for BI and AI

A local-first portfolio project for payment streaming, three-way financial
reconciliation, governed analytics and a read-only bilingual analytics agent.
The data/application stack is intended to run locally; planned model inference
uses the user's Google free API and requires network access and available quota.

## Current implementation

Implemented source files cover the payment simulator, Kafka-to-Delta Bronze,
Silver contract validation/quarantine and durable event-time routing/history correction.
Milestone records contain earlier execution evidence up to checkpoint 3.2.
Lifecycle/current-state/STUCK, financial sources/reconciliation, Gold, orchestration,
authenticated serving/BI, privacy lifecycle and the analytics agent remain planned.
Do not treat the design diagrams as an already deployed system.

## Project documents

- [Documentation map](docs/README.md): requirements, architecture, planning, data,
  reviews, learning/evidence and preserved historical records.
- [Mentor workflow](.agents/README.md): session startup, bounded execution, tests,
  Vietnamese learning notes and evidence-based progress handoff.
- [SRS v4.1 review draft](docs/requirements/srs.md): confirmed scope and proposed acceptance gates.
- [Execution roadmap and progress](docs/planning/implementation_roadmap.md): phase order,
  current status and links to ten phase-sized milestone plans.
- [Selected stack and execution rules](docs/planning/stack_and_rules.md): technology
  baseline, shared interfaces, evidence rules and final acceptance targets.
- [Architecture and delivery plan](docs/architecture/platform_design.md): components,
  trust boundaries, ADRs and M0–M8 implementation gates.
- [Synthetic data catalog](docs/data/synthetic_data_catalog.md): source schemas, keys,
  generation order, hidden truth and downstream table inventory.
- [System consistency review](docs/reviews/system_consistency_review.md): observed mismatches,
  documentation fixes and runtime/CI follow-up work.
- [Historical Silver milestone record](docs/archive/milestones/milestone_3_silver_streaming.md):
  prior implementation decisions and test evidence, superseded for current planning.

## Verification status

P1.1 was freshly verified on 2026-12-03: a new locked application environment passed
50 unit/contract tests, and an isolated Java 17 / Spark 3.5.3 / Delta 3.2.0 image
passed the offline Delta smoke. The earlier interpreter failure was reproduced only
in the restricted sandbox; the installed host Python 3.12.10 works with authorized
access. See the [runtime runbook](docs/planning/runtime_baseline.md) and
[verification evidence](docs/evidence/P1.1/2026-12-03-runtime-baseline.md).
P1.2 then passed 50 unit/contract tests, 13 local Bronze/Silver Spark integration
tests and one disposable MinIO/S3A test, all without skips. Setup/assertion/skip
injections each failed as expected. The workflow now separates required local
checks from the opt-in external check and retains JUnit reports. See the
[CI runbook](docs/planning/ci_checks.md) and [P1.2 evidence](docs/evidence/P1.2/2026-12-03-ci-checks.md).
P1.3 is now accepted locally: persistent main Compose adopted restored named
volumes, separated bootstrap/simulator/Spark identities, passed real G0 publication,
Spark checkpoint continuation and six denial checks across service replacement.
Final batch: 85 unit tests passed. See the [persistent runtime runbook](docs/planning/persistent_runtime.md)
and [acceptance evidence](docs/evidence/P1.3/2026-12-03-persistent-runtime.md).
P1.4 then passed 105 unit tests plus actual broker outage/replay, strict Spark
missing-offset rejection and required G0 export failure checks. See the
[source failure/replay contract](docs/planning/source_reliability.md).
These are local results; hosted CI, long outage/backlog benchmarks and full
new-stack compatibility remain separate gates.

P1.5a now verifies the isolated catalog reader: HMS 3.1.3/PostgreSQL 16.16/Trino 484
read Spark Delta BIGINT/UTC correctly after append and restart. This administrative
fixture does not prove authenticated scopes or BI delegation. See the
[catalog gate](docs/planning/catalog_compatibility.md); full P1.5 remains PARTIAL.
P1.5b adds direct HTTPS/password Trino identities, separate engine row scopes and
correlated audit, accepted with 23 Docker checks and 110 unit passes. Superset viewer
delegation and the other P1.5 gates remain open; see the
[authenticated reader runbook](docs/planning/trino_authentication.md).
P1.5c verifies dbt through a private Spark Thrift writer: exact Delta/HMS/Trino
readback, duplicate-free reruns/corrections/replay, visible SQL/outage failure and
container replacement passed 32 runtime assertions and four dbt builds. Unit suite:
119 passed without skips. See the [writer runbook](docs/planning/dbt_writer_compatibility.md).
Historical counts are not added to these fresh results.

Ad-hoc YAML defaults and the preserved legacy Compose retain development settings;
the accepted main deployment requires explicit scoped credentials. Governance
beyond this local foundation remains unfinished. Use synthetic data only.
A clean one-command end-to-end demo and its
verified runbook are future acceptance deliverables, not current capabilities.

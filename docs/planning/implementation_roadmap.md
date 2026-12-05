# Implementation Roadmap and Progress

Baseline: 2026-12-03. This is the execution plan agreed in the planning conversation,
now split into phase-sized documents. Publishing the plan completes documentation
work only; it does not start implementation, install services or verify runtime gates.

## 1. Read this set in order

1. This file: phase order, dependencies and current progress.
2. [Selected stack and execution rules](stack_and_rules.md): tools, interfaces,
   budgets, Definition of Done and final acceptance targets.
3. Open the relevant phase below for milestone-level objective, output and validation.

The [SRS](../requirements/srs.md) owns requirements; the [architecture plan](../architecture/platform_design.md)
owns component/trust-boundary reasoning; the [synthetic catalog](../data/synthetic_data_catalog.md)
owns detailed proposed source contracts. The [consistency review](../reviews/system_consistency_review.md)
tracks the known defects. This roadmap owns delivery order and execution status.

Agent continuation follows [session start](../../.agents/workflows/start-session.md),
the active phase and [current handoff](state/project-state.md).
The handoff is a resume cache; it never overrides code, actual tests or this progress ledger.

## 2. Phase map

| Phase | Objective | Dependency | Earlier gate | Current status |
| --- | --- | --- | --- | --- |
| [P0 — Freeze the execution baseline](phases/phase_00_baseline.md) | One execution baseline exists | Confirmed design | Planning baseline | DONE |
| [P1 — Restore the runtime and validate the stack](phases/phase_01_foundation.md) | Fresh tests run | P0 | M0 | PARTIAL |
| [P2 — Build the coherent synthetic source world](phases/phase_02_synthetic_sources.md) | All required inputs originate from one deterministic business world | P1 | M1 | PARTIAL |
| [P3 — Complete streaming and a governed operational slice](phases/phase_03_operational_slice.md) | A real Operations question in VI/EN flows from a model tool to scoped data with freshness and denial evidence | P2 + P1 serving | M2 | PARTIAL |
| [P4 — Build the financial data product and three-way reconciliation](phases/phase_04_financial_product.md) | Reconciliation agrees with hidden truth, survives correction/retry and supports reproducible current/pinned results without relying on unlimited Delta time travel. | P2 + P3 foundation | M3 | TODO |
| [P5 — Publish shared executable semantics and BI](phases/phase_05_semantics_bi.md) | BI, metric tools and approved SQL share executable definitions | P3 + P4 | M4 | TODO |
| [P6 — Build the authorized context data product](phases/phase_06_context_product.md) | Context has reproducible sources, versions, permissions and lifecycle | P2 documents + P5 | M5 | TODO |
| [P7 — Complete the bounded analytics agent and application](phases/phase_07_analytics_application.md) | Operations and Finance have real-model evidence for correct scoped metric/SQL answers, session follow-ups, citations and explicit clarification/abstention. | P5 + P6 | M6 | TODO |
| [P8 — Complete privacy lifecycle and adversarial hardening](phases/phase_08_privacy_hardening.md) | Access rights and PII lifecycle are verified across the exposed surfaces, not only at the UI | P5–P7; foundation from P2 | M7 | TODO |
| [P9 — Evaluate, benchmark and package the portfolio](phases/phase_09_evaluation_handoff.md) | A new user can reproduce the local demonstration | All mandatory P1–P8 gates | M8 | PARTIAL |

Read milestones within a phase in ID order. One learner follows this order by default;
document-source preparation can happen earlier, but dependent publication gates cannot
be marked complete before their inputs exist. Relative effort is recorded per phase;
there is no invented deadline or percentage-complete estimate.

## 3. How completion is marked

- **[x] D:** completed documentation/decision work.
- **[x] H:** an implemented mechanism with historical evidence; fresh regression remains.
- **PARTIAL:** some code/artifacts exist, but the entire new milestone is unfinished.
- **IMPLEMENTED_UNVERIFIED:** existing mechanism must pass a fresh required regression.
- **BLOCKED:** a concrete dependency prevents verification; record the condition.
- **TODO:** not performed. Runtime DONE is reserved for the shared Definition of Done.

Do not mark a whole v4 phase DONE just because a related old checkpoint passed.
Each detailed phase records its milestone statuses and current evidence. Update both
that file and this index after each accepted milestone; keep prior evidence references.

## 4. Completed work carried forward

- [x] **D — P0.1:** scope, personas, API/cloud boundary, budget and exclusions recorded.
- [x] **D — P0.2:** synthetic source schemas, grain/keys and financial movement example.
- [x] **D — P0.3:** seventeen consistency findings documented and routed to delivery work.
- [x] **D — P0.4:** this modular roadmap, selected Django application stack and cross-links.
- [x] **H — Bronze mechanism:** Kafka-to-Delta ingestion, lineage and checkpoint evidence;
  reused by P3.1, which still needs fresh regression.
- [x] **H — Silver 3.1 mechanism:** strict validation, quarantine and circuit breaker;
  P3.2 still has remaining batch-schema/physical-constraint work.
- [x] **H — Silver 3.2 mechanism:** durable routing journal, unique history, late DLQ and
  idempotent history correction; native-state/Gold completion is not implied.

Historical records: [Bronze handoff](../archive/milestones/milestone_2_spark_bronze_ingestion.md),
[Silver milestone](../archive/milestones/milestone_3_silver_streaming.md),
[routing execution record](../archive/milestones/milestone_3_2_execution_plan.md).
The records describe 55 passed tests at checkpoint 3.1 and seven added routing tests
with regression at checkpoint 3.2; do not add these into a claimed fresh suite result.

## 5. Current incomplete work and next action

| Area | Current state | Delivery location |
| --- | --- | --- |
| Python runtime | P1.1 DONE on 2026-12-03: fresh locked app venv, 50 unit/contract tests passed; Java 17 Spark/Delta offline smoke passed ([evidence](../evidence/P1.1/2026-12-03-runtime-baseline.md)) | P1.1 |
| Required integration CI | P1.2 DONE locally: split jobs, strict skips, 50 unit/13 Spark/1 external passes, three expected child failures; hosted workflow not dispatched ([evidence](../evidence/P1.2/2026-12-03-ci-checks.md)) | P1.2 |
| Persistent storage/credentials/config | P1.3 DONE locally: main persistent deployment, scoped init/simulator/Spark identities, recreate/checkpoint/denial checks accepted; 85 unit passes ([evidence](../evidence/P1.3/2026-12-03-persistent-runtime.md)) | P1.3 |
| Source reliability | P1.4 DONE locally: strict missing offsets, acknowledged delivery accounting, required export failure, bounded retry/retained-envelope replay; 105 unit passes plus real outage/loss checks ([evidence](../evidence/P1.4/2026-12-03-source-reliability.md)) | P1.4 |
| New stack interoperability | P1.5 PARTIAL: catalog reader, authenticated scopes/audit and dbt/Thrift writer accepted; latest 32 runtime assertions, four dbt builds, 119 unit passes. Superset viewer delegation, Django, model and full freeze remain ([catalog](../evidence/P1.5/2026-12-04-catalog.md), [authentication](../evidence/P1.5/2026-12-04-trino-auth.md), [writer](../evidence/P1.5/2026-12-04-dbt-writer.md)) | P1.5 |
| Payment simulator/G0 | Existing v1; determinism/time/pacing and expanded sources incomplete | P2 |
| Lifecycle/STUCK/operational Gold | Not implemented | P3.3–P3.4 |
| Financial sources/reconciliation | Source schemas only | P2.3/P4 |
| Shared semantics and governed BI | Design only | P5 |
| Context and complete agent | Design only | P6/P7 |
| Privacy lifecycle/security proof | Design only | P8 |
| Final benchmark/evaluation/handoff | Initial documentation only | P9 |

**Next execution milestone: P1.5.** P1.1–P1.4 are DONE with local evidence;
phase P1 remains PARTIAL. Validate and freeze the selected stack before dependent
implementation, preserving adopted volumes, backups and original rollback sources. Do not resume old lifecycle checkpoint 3.3
ahead of remaining foundation/simulator dependencies. Reuse Bronze/Silver code.

## 6. Change control

Keep the selected stack in the shared rules file. Pin new exact patches/image digests
at P1.5 after compatibility checks. A failed gate requires a documented fix/review;
it does not authorize silent architecture substitution, paid fallback or lost-data reset.
Cloud showcase stays optional; migration readiness is an evidence-backed design claim
until a target deployment has actually been exercised.

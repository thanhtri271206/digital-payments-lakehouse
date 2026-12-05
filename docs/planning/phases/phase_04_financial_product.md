# P4 — Build the financial data product and three-way reconciliation

[Roadmap and progress](../implementation_roadmap.md) · [Stack and rules](../stack_and_rules.md)

- **Status:** TODO — design and source contracts exist, not financial implementation.
- **Dependency:** P2 financial sources and the ingestion/contract/recovery foundation from P3. New writer and publication identities were validated in P1.
- **Previous gate mapping:** M3.
- **Relative effort:** Large.
- **Learn first:** Immutable ledger entries, SCD2 joins, movement-aware matching, source completeness, orchestration and certified publication.

Read milestones in ID order unless a dependency is explicitly stated otherwise.
Statuses record the planning baseline on 2026-12-03; they are not new runtime results.

## P4.1 — Ingest ledger and reference changes

- **Status:** TODO.
- **Current evidence:** The existing source code contains payment ingestion only.
- **Objective:** Build validated financial/reference inputs with the correct grain and history.
- **Deliverables:** Simulated CDC envelope ingestion, ledger entry normalization/deduplication, merchant SCD2 and current user projection.
- **Validation / Definition of Done:** CDC op is separate from business posting kind; replay does not duplicate ledger entries; merchant enrichment uses event-time validity; journal balance and account relationships hold.

## P4.2 — Ingest version-aware external files

- **Status:** TODO.
- **Current evidence:** Partner/bank file intake and manifests are not implemented.
- **Objective:** Handle duplicate delivery and corrected evidence explicitly.
- **Deliverables:** Manifest/checksum/schema checks, raw file row lineage, source-version validation, active-version selection and expected-part inventory.
- **Validation / Definition of Done:** Same file/version redelivery does not ingest twice; corrected v2 changes active input while preserving v1; missing parts are detectable; ambiguous metadata is withheld from publication.

## P4.3 — Implement dbt reconciliation models

- **Status:** TODO.
- **Current evidence:** No dbt project or reconciliation SQL is present.
- **Objective:** Classify financial exceptions deterministically using comparable amounts.
- **Deliverables:** Staging/intermediate/final dbt models; exact-reference then unique-composite matching; seven existing break labels; primary classification precedence with secondary evidence.
- **Validation / Definition of Done:** Match within partner/currency/capture-refund context; compare ledger gross to partner gross and partner net to bank cash; never count both ledger legs as payment volume; ambiguous matches are quarantined and cannot be chosen arbitrarily. Freeze precedence in fixtures before final evaluation.

## P4.4 — Orchestrate EOD, completeness and grace-period handling

- **Status:** TODO.
- **Current evidence:** Airflow EOD orchestration is not implemented.
- **Objective:** Make scheduled and corrected runs operationally reliable.
- **Deliverables:** DAG tasks for ledger cutoff, required source/part checks, initial T+1 execution, late-file rerun, bounded retries, grace period and SLA state.
- **Validation / Definition of Done:** Missing source remains INCOMPLETE; corrected/late input starts an idempotent new version; deadline breach is distinguished from a still-open grace period; failure does not pretend reconciliation completed.

## P4.5 — Publish and query certified result versions

- **Status:** TODO.
- **Current evidence:** Run manifests, output snapshots and publication pointers are planned.
- **Objective:** Support latest usable financial results and selectable historical runs.
- **Deliverables:** Immutable result snapshots, run/input/code/semantic manifests, publication pointer and current/pinned run query contract.
- **Validation / Definition of Done:** Commit the pointer last; crash between table writes leaves outputs unpublished; v1/v2 remain reproducible; latest attempted INCOMPLETE status is visible even when an older certified run is served. Certified may include COMPLETED_WITH_BREAKS and does not mean zero exceptions.

## Phase exit gate

Reconciliation agrees with hidden truth, survives correction/retry and supports reproducible current/pinned results without relying on unlimited Delta time travel.

For every milestone, capture the shared evidence bundle defined in the stack/rules
file and update this phase plus the roadmap index. Do not mark the whole phase DONE
while a mandatory milestone is BLOCKED, PARTIAL or IMPLEMENTED_UNVERIFIED.

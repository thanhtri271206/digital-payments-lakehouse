# P0 — Freeze the execution baseline

[Roadmap and progress](../implementation_roadmap.md) · [Stack and rules](../stack_and_rules.md)

- **Status:** DONE — documentation only.
- **Dependency:** Confirmed discovery choices and the existing SRS, schema catalog and consistency review.
- **Previous gate mapping:** Planning baseline.
- **Relative effort:** Small.
- **Learn first:** Requirements traceability, dataset grain, architecture boundaries and evidence-based completion.

Read milestones in ID order unless a dependency is explicitly stated otherwise.
Statuses record the planning baseline on 2026-12-03; they are not new runtime results.

## P0.1 — Confirm product scope

- **Status:** DONE.
- **Current evidence:** D — confirmed discovery decisions recorded in the SRS.
- **Objective:** Freeze the purpose, users and boundaries of the portfolio.
- **Deliverables:** Core/optional/out-of-scope definitions; total budget below VND 100,000; local data/application deployment; external Google inference; optional cloud showcase.
- **Validation / Definition of Done:** Check that Operations and Finance, bilingual answers, session-only context, scoped SQL, Steward access and privacy lifecycle are included without importing the course rubric.

## P0.2 — Freeze source and logical data contracts

- **Status:** DONE.
- **Current evidence:** D — synthetic data catalog and financial example are written.
- **Objective:** Use one consistent business world and explicit source grains.
- **Deliverables:** Eleven generated input datasets, generation metadata, three hidden truth datasets, seeded system data and pipeline-derived outputs; keys and capture/refund relationships.
- **Validation / Definition of Done:** Inspect the gross/fee/net example, balanced ledger legs, file correction identity, merchant intervals and public/private user-key mapping for consistency.

## P0.3 — Route review findings into delivery work

- **Status:** DONE.
- **Current evidence:** D — seventeen findings are documented and mapped by this roadmap.
- **Objective:** Prevent known reliability, security and verification gaps from disappearing behind new features.
- **Deliverables:** Remediation ownership by milestone: environment/CI/storage/config/delivery in P1; simulator determinism/time/pacing in P2; remaining enforcement and lifecycle coverage in later phases.
- **Validation / Definition of Done:** Every open finding in the consistency review has a remediation or acceptance gate; historical test counts remain clearly historical.

## P0.4 — Publish the modular execution baseline

- **Status:** DONE.
- **Current evidence:** D — completed by writing and cross-linking this documentation set; no runtime execution.
- **Objective:** Record the agreed plan without one oversized implementation document.
- **Deliverables:** Roadmap index and progress ledger, shared stack/rules document, ten phase documents, and navigation from the SRS, architecture plan and README; Django is the selected application framework.
- **Validation / Definition of Done:** Check local Markdown links, milestone uniqueness, P0–P9 coverage, status consistency and whitespace. Do not claim that writing the plan passes any runtime gate.

## Phase exit gate

One execution baseline exists; stack, milestone IDs, status semantics and review findings are consistent across the documents.

For every milestone, capture the shared evidence bundle defined in the stack/rules
file and update this phase plus the roadmap index. Do not mark the whole phase DONE
while a mandatory milestone is BLOCKED, PARTIAL or IMPLEMENTED_UNVERIFIED.

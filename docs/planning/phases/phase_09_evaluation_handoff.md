# P9 — Evaluate, benchmark and package the portfolio

[Roadmap and progress](../implementation_roadmap.md) · [Stack and rules](../stack_and_rules.md)

- **Status:** PARTIAL — initial documentation exists; no final evaluation, benchmark or handoff is complete.
- **Dependency:** All mandatory P1–P8 gates have passed with fresh evidence.
- **Previous gate mapping:** M8.
- **Relative effort:** Medium/Large.
- **Learn first:** Measurement design, reproducibility, result slicing, quota-aware evaluation and engineering communication.

Read milestones in ID order unless a dependency is explicitly stated otherwise.
Statuses record the planning baseline on 2026-12-03; they are not new runtime results.

## P9.1 — Run the frozen final evaluation

- **Status:** TODO.
- **Current evidence:** No final real-model evaluation corpus/run exists.
- **Objective:** Measure agent correctness and security without leaking answers or selecting only successful attempts.
- **Deliverables:** Frozen case IDs, gold outputs/policies, metric/model versions and scoring; resumable real-model runs with persona/language/retrieval slices.
- **Validation / Definition of Done:** Meet shared accuracy, ambiguity, follow-up, retrieval and security gates; keep failed attempts and report provider unavailability/completion rate separately. Do not silently rerun failures into a replacement score.

## P9.2 — Benchmark resources, freshness and recovery

- **Status:** TODO.
- **Current evidence:** Historical smoke evidence is not the final load/recovery benchmark.
- **Objective:** Substantiate streaming and local-resource claims with declared workloads.
- **Deliverables:** Steady-state, concentrated burst, 2-minute crash, 15-minute outage/backlog catch-up and isolated 1M/5M runs; cold/warm resource and latency reports.
- **Validation / Definition of Done:** Report both transactions and lifecycle events, on-time freshness versus lateness/outage, memory/disk growth and no financial duplication. Historical accelerated timestamps cannot demonstrate live emission or SLO.

## P9.3 — Deliver reproducible operation

- **Status:** TODO.
- **Current evidence:** README exists but correctly states that a complete one-command demo is not implemented yet.
- **Objective:** Make the project runnable and recoverable by another engineer.
- **Deliverables:** One-command data/application startup after prerequisite/secrets setup; health checks; clean-start, restore/replay, reset and troubleshooting runbooks.
- **Validation / Definition of Done:** Execute a clean-start rehearsal; model unavailable still permits deterministic data/policy checks; destructive reset is never a default startup step; exported artifacts contain no secrets.

## P9.4 — Document and check migration readiness

- **Status:** TODO.
- **Current evidence:** A reference migration outline exists but has not been exercised as a cloud deployment.
- **Objective:** Preserve business logic while making future cloud deployment bounded and explainable.
- **Deliverables:** Reference AWS storage/managed Spark-SQL mapping, deployment/secrets/catalog/identity/policy/checkpoint inventory, parity fixtures and known incompatibilities.
- **Validation / Definition of Done:** Distinguish configuration/adapters from business-logic changes; review safe replay/checkpoint cutover and rollback; label unexecuted cloud migration honestly. No cloud resources or new spending are required for this gate.

## P9.5 — Package the portfolio and final status

- **Status:** PARTIAL.
- **Current evidence:** SRS, architecture, source catalog, review and README provide initial design documentation, not a finished portfolio.
- **Objective:** Connect each advertised capability to observed proof and defensible trade-offs.
- **Deliverables:** Final README, architecture diagrams, ADRs, screenshots/video, demo script, evidence map, learning notes, cost ledger and completion report.
- **Validation / Definition of Done:** Every implemented/tested/measured claim has a matching evidence reference; remaining limitations and optional work are explicit; phase and milestone states agree with the final validation report.

## Phase exit gate

A new user can reproduce the local demonstration; all portfolio claims have evidence, limitations and matching current statuses; cloud execution is not required.

For every milestone, capture the shared evidence bundle defined in the stack/rules
file and update this phase plus the roadmap index. Do not mark the whole phase DONE
while a mandatory milestone is BLOCKED, PARTIAL or IMPLEMENTED_UNVERIFIED.

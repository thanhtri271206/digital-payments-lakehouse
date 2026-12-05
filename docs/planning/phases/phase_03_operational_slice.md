# P3 — Complete streaming and a governed operational slice

[Roadmap and progress](../implementation_roadmap.md) · [Stack and rules](../stack_and_rules.md)

- **Status:** PARTIAL — Bronze and Silver checkpoint mechanisms have historical evidence; lifecycle, Gold and governed consumption remain open.
- **Dependency:** P2 plus the serving/authentication infrastructure from P1.
- **Previous gate mapping:** M2.
- **Relative effort:** Large.
- **Learn first:** Ranked lifecycle projections, dynamic timers, native window state, idempotent correction and engine-enforced access.

Read milestones in ID order unless a dependency is explicitly stated otherwise.
Statuses record the planning baseline on 2026-12-03; they are not new runtime results.

## P3.1 — Regress Bronze ingestion and recovery

- **Status:** IMPLEMENTED_UNVERIFIED.
- **Current evidence:** H — existing Bronze code and milestone evidence cover Kafka ingestion, Delta output and checkpoints; this is not fresh verification.
- **Objective:** Keep the working source-to-Bronze mechanism while validating the P1/P2 changes.
- **Deliverables:** Raw payload and Kafka delivery lineage, consistent UTC/partition interpretation, strict loss handling and checkpoint recovery evidence.
- **Validation / Definition of Done:** Compare emitted/delivered/Bronze counts; restart the same checkpoint; exercise failure and retained-source replay. Mark DONE only after a fresh required integration run.

## P3.2 — Regress and finish Silver validation/routing contracts

- **Status:** PARTIAL.
- **Current evidence:** H — checkpoint 3.1 validation/quarantine/breaker and checkpoint 3.2 durable journal/history/DLQ correction exist; batch schema and physical CHECK coverage remain open.
- **Objective:** Preserve auditable routing without overstating native Spark completion.
- **Deliverables:** Validated staging, quarantine, exact breaker boundaries, frozen journal retry policy, unique event history and acknowledged late correction; batch schema-change and physical constraint enforcement.
- **Validation / Definition of Done:** Test exactly 5% versus greater-than-5%, min batch size, 120s equality, behind-watermark routing, conflicting IDs, partial sink failure, retry and schema changes. State explicitly that correction currently targets history before dependent projections are completed.

## P3.3 — Implement lifecycle and STUCK/current state

- **Status:** TODO.
- **Current evidence:** Checkpoint 3.3 remains the next unfinished lifecycle work.
- **Objective:** Produce one reliable current-state row per transaction without losing history.
- **Deliverables:** Monotonic state ranking, terminal lock, first terminal outcome, full refund legality, conflict exceptions, dynamic STUCK/unstick and was_ever_stuck.
- **Validation / Definition of Done:** Lower-rank late events never roll state backward or reset the deadline; an independent 15-second timer sweep works on idle input. Lifecycle/timer/correction writes serialize per target and reread state after obtaining the shared writer lock.

## P3.4 — Implement operational Gold and stateful windows

- **Status:** TODO.
- **Current evidence:** Operational Gold and degradation aggregation are planned only.
- **Objective:** Compute useful operational metrics with genuine stateful-streaming evidence.
- **Deliverables:** Native stateful 1m/5m aggregates, explicit success numerator/denominator, latency, degradation and hysteresis; affected-window rebuild after late correction.
- **Validation / Definition of Done:** Check no double counting, minimum volumes, baseline comparison, two-window recovery and catch-up behavior. Keep the durable history journal; native window state is a separate implemented and benchmarked mechanism.

## P3.5 — Deliver the first governed end-to-end question

- **Status:** TODO.
- **Current evidence:** No scoped serving/model application slice is implemented.
- **Objective:** Prove the full integration on one metric before broadening the agent.
- **Deliverables:** One operational metric exposed through Trino and a Django metric tool to the Google API, with VI/EN questions and query provenance.
- **Validation / Definition of Done:** Two Ops users ask the same question and receive their own scopes; engine audit identifies the principal; forbidden data is denied below the UI; answer shows the measured freshness.

## Phase exit gate

A real Operations question in VI/EN flows from a model tool to scoped data with freshness and denial evidence; native state and remaining Silver contract gaps are addressed.

For every milestone, capture the shared evidence bundle defined in the stack/rules
file and update this phase plus the roadmap index. Do not mark the whole phase DONE
while a mandatory milestone is BLOCKED, PARTIAL or IMPLEMENTED_UNVERIFIED.

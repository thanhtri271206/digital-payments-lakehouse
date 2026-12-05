# P2 — Build the coherent synthetic source world

[Roadmap and progress](../implementation_roadmap.md) · [Stack and rules](../stack_and_rules.md)

- **Status:** PARTIAL — payment simulator and transaction G0 exist, but the expanded generator contract is unfinished.
- **Dependency:** P1, including a runnable test environment and reliable source publication.
- **Previous gate mapping:** M1.
- **Relative effort:** Large.
- **Learn first:** Seeded generation, fixed clocks, source grain/cardinality, double-entry postings, event/ingestion time and privacy-safe keys.

Read milestones in ID order unless a dependency is explicitly stated otherwise.
Statuses record the planning baseline on 2026-12-03; they are not new runtime results.

## P2.1 — Correct and extend the existing simulator

- **Status:** PARTIAL.
- **Current evidence:** PaymentSimulator and tests exist; fixed timeline determinism, causal OOO/delay behavior, scenario coverage and actual live pacing are incomplete.
- **Objective:** Generate trustworthy fixtures before building the new evaluation corpus.
- **Deliverables:** Fixed base clock, scenario namespace and artifact digest; immutable business timestamps under delivery delay; explicit expiry/refund/cutoff/clock-quality scenarios; historical versus paced-live modes.
- **Validation / Definition of Done:** Identical inputs reproduce normalized artifacts including business timestamps; OOO does not deliver an event before it happened; measured live event rate matches configuration; future/invalid clocks cannot silently poison routing state.

## P2.2 — Generate masters and accounts

- **Status:** TODO.
- **Current evidence:** Existing code selects IDs from fixed pools rather than producing the complete source datasets.
- **Objective:** Establish the referential and privacy foundation of all business sources.
- **Deliverables:** Partners, merchant validity intervals, analytical user profiles, restricted synthetic identities and wallet accounts using the catalog contracts.
- **Validation / Definition of Done:** Validate foreign keys, one current merchant interval, no overlapping SCD2 ranges, account ownership/currency and stable user mappings; payment events contain no contact PII.

## P2.3 — Generate financial evidence and file versions

- **Status:** TODO.
- **Current evidence:** No ledger/settlement/bank generator implementation is present.
- **Objective:** Produce ledger, partner and bank sources from the same capture/refund movement plan.
- **Deliverables:** Balanced ledger journals; partner gross/fee/net rows; transaction-level bank cash movements; external file manifests; missing, duplicate, orphan, wrong-amount, late and corrected-v2 fixtures.
- **Validation / Definition of Done:** DEBIT=CREDIT by journal/currency; capture/refund references are distinct; gross-to-gross and net-to-cash comparisons agree in clean cases; duplicate delivery is not mislabeled as a correction.

## P2.4 — Generate context inputs and hidden truth

- **Status:** PARTIAL.
- **Current evidence:** Transaction G0 exists; document inputs, generation manifest, financial/scenario truth and evaluation seeds are not implemented.
- **Objective:** Prepare evidence for both retrieval and independent evaluation.
- **Deliverables:** Versioned synthetic documents; generation manifest; truth_transactions, truth_reconciliation and truth_scenarios; policy/metric/question seed configuration.
- **Validation / Definition of Done:** Use at least three business dates and incidents; distinguish event time from available_at; block consumers from gold labels; do not place hidden causes in agent examples.

## P2.5 — Seed identity/scope and privacy control state

- **Status:** TODO.
- **Current evidence:** The new schema is documented but authenticated grants/suppression are not implemented.
- **Objective:** Make privacy and isolation testable from the first governed slice.
- **Deliverables:** Ops/Finance users with disjoint scopes, Analyst/Risk/Steward and no-scope/disabled principals; versioned policies; protected identity mapping; privacy requests and persistent suppression.
- **Validation / Definition of Done:** Same-role users have different effective grants; absent required scope denies access; suppression survives restart and is applied before publication.

## Phase exit gate

All required inputs originate from one deterministic business world; source defects are deliberate and labeled in hidden truth; downstream results are never independently fabricated.

For every milestone, capture the shared evidence bundle defined in the stack/rules
file and update this phase plus the roadmap index. Do not mark the whole phase DONE
while a mandatory milestone is BLOCKED, PARTIAL or IMPLEMENTED_UNVERIFIED.

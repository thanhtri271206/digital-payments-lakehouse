# P5 — Publish shared executable semantics and BI

[Roadmap and progress](../implementation_roadmap.md) · [Stack and rules](../stack_and_rules.md)

- **Status:** TODO — twelve proposed metric definitions and access rules are documented only.
- **Dependency:** P3 operational and P4 financial data products, with engine identities working from P1.
- **Previous gate mapping:** M4.
- **Relative effort:** Medium/Large.
- **Learn first:** Metric grain, ratios, temporal dimensions, scoped aggregation, generated SQL and BI principal propagation.

Read milestones in ID order unless a dependency is explicitly stated otherwise.
Statuses record the planning baseline on 2026-12-03; they are not new runtime results.

## P5.1 — Implement the executable metric registry

- **Status:** TODO.
- **Current evidence:** The SRS contains twelve initial metric definitions, not their executable registry.
- **Objective:** Make reviewed business meaning consumable by both BI and AI.
- **Deliverables:** Versioned metric IDs, VI/EN aliases, owner, grain, formula/time axis, units, allowed dimensions/joins and generated query/view definitions.
- **Validation / Definition of Done:** Freeze business fixtures for full refunds, zero denominator, SCD2, cutoff, duplicate events and percentage rollups; counts/money remain exact; no independent BI-versus-agent formulas.

## P5.2 — Apply scope before aggregation

- **Status:** TODO.
- **Current evidence:** Row/catalog/column enforcement is not implemented in the current path-based lakehouse.
- **Objective:** Prevent correct-looking aggregates from exposing unauthorized source rows.
- **Deliverables:** Approved serving views/queries and file-based engine rules compiled from trusted role/scope grants; explicit global grants and versioned policy publication.
- **Validation / Definition of Done:** Direct SQL, metric tool and BI produce the same authorized result; deny missing required scope, forbidden catalogs/columns and alternate registrations; do not filter after a global SUM. Use union within a scope dimension and intersection across required dimensions.

## P5.3 — Build Operations and Finance dashboards

- **Status:** TODO.
- **Current evidence:** No Superset services or dashboards exist.
- **Objective:** Demonstrate practical governed consumption of both data products.
- **Deliverables:** Payment Operations and Finance/Reconciliation dashboards with meaningful filters, freshness/completeness, current/pinned versions and viewer identity propagation.
- **Validation / Definition of Done:** Confirm effective identity in Trino audit for dashboard and SQL exploration. Keep shared result caches disabled until principal/policy/run isolation is proven; no shared administrator connection or chart filter substitutes for RLS.

## P5.4 — Publish semantics and detect definition drift

- **Status:** TODO.
- **Current evidence:** Metadata publication and definition parity checks are planned.
- **Objective:** Keep registry, generated SQL, documents and consumers synchronized.
- **Deliverables:** Versioned metric metadata publication, generated-artifact drift checks, dashboard definition export and a semantic change/version procedure.
- **Validation / Definition of Done:** A new metric version cannot silently rewrite the meaning of a retained financial report; compatible metadata remains attached to pinned runs; CI detects manual formula drift.

## Phase exit gate

BI, metric tools and approved SQL share executable definitions; scope, version and result parity are proven rather than inferred from UI filters.

For every milestone, capture the shared evidence bundle defined in the stack/rules
file and update this phase plus the roadmap index. Do not mark the whole phase DONE
while a mandatory milestone is BLOCKED, PARTIAL or IMPLEMENTED_UNVERIFIED.

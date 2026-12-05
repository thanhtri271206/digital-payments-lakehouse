# P6 — Build the authorized context data product

[Roadmap and progress](../implementation_roadmap.md) · [Stack and rules](../stack_and_rules.md)

- **Status:** TODO — context schemas and retrieval behavior are designed, not implemented.
- **Dependency:** P2 document sources and the P5 metric registry. Raw document preparation can start earlier, but this phase's publication gate follows P5.
- **Previous gate mapping:** M5.
- **Relative effort:** Medium.
- **Learn first:** Metadata provenance, document versioning, full-text retrieval, availability time and permission-aware indexing.

Read milestones in ID order unless a dependency is explicitly stated otherwise.
Statuses record the planning baseline on 2026-12-03; they are not new runtime results.

## P6.1 — Publish structured metadata

- **Status:** TODO.
- **Current evidence:** The schema/metric registry is not yet published for model consumption.
- **Objective:** Produce reliable context from the same definitions used by the platform.
- **Deliverables:** Metadata for schema/grain/joins, sensitivity, metric aliases/examples, freshness, run selection and semantic versions.
- **Validation / Definition of Done:** Exclude raw contact PII, hidden G0/answer labels and gold SQL/results; approved examples are distinct from the evaluation set; only authorized assets appear in discovery.

## P6.2 — Implement the document pipeline

- **Status:** TODO.
- **Current evidence:** No document ingestion/index code exists.
- **Objective:** Create a durable refreshable context corpus rather than a static prompt dump.
- **Deliverables:** Validation/classification, chunk identity, hashes, source/version references, access labels, effective/available times and atomic index-version publication.
- **Validation / Definition of Done:** Reingestion is idempotent; interrupted refresh cannot publish half an index; the current/retained/deleted source versions are distinguishable; future knowledge is not presented as available historical evidence.

## P6.3 — Implement authorized lexical retrieval

- **Status:** TODO.
- **Current evidence:** No retrieval backend is implemented.
- **Objective:** Meet the small-corpus requirement without adding a vector platform.
- **Deliverables:** PostgreSQL full-text/tag search with VI/EN aliases and role/scope/version/availability filtering before results reach the model.
- **Validation / Definition of Done:** Measure top-5 evidence recall using authorized queries; test same-role disjoint scopes and no-scope users; unauthorized or future-unavailable documents are never returned. Vector search remains optional rather than an automatic fallback.

## P6.4 — Propagate document changes and deletions

- **Status:** TODO.
- **Current evidence:** Index/cache/session invalidation is not implemented.
- **Objective:** Prevent stale evidence or revoked content from resurfacing in retrieval/follow-up.
- **Deliverables:** Idempotent update/delete handling, index version switch and invalidation of affected cached/session context.
- **Validation / Definition of Done:** Update, delete, revoke and reindex fixtures reflect the new eligibility immediately at the defined publication boundary; a follow-up must reauthorize rather than reuse a cached grant.

## Phase exit gate

Context has reproducible sources, versions, permissions and lifecycle; retrieval quality is measured independently of model answer quality.

For every milestone, capture the shared evidence bundle defined in the stack/rules
file and update this phase plus the roadmap index. Do not mark the whole phase DONE
while a mandatory milestone is BLOCKED, PARTIAL or IMPLEMENTED_UNVERIFIED.

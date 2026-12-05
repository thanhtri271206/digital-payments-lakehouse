# P8 — Complete privacy lifecycle and adversarial hardening

[Roadmap and progress](../implementation_roadmap.md) · [Stack and rules](../stack_and_rules.md)

- **Status:** TODO — lifecycle and attack coverage are designed only.
- **Dependency:** P5–P7 exposed data/context/application surfaces; identity policies and suppression were started in P2, not postponed to this phase.
- **Previous gate mapping:** M7.
- **Relative effort:** Large.
- **Learn first:** Revocation, logical versus physical deletion, protected audit, per-copy inventory and replay-safe privacy.

Read milestones in ID order unless a dependency is explicitly stated otherwise.
Statuses record the planning baseline on 2026-12-03; they are not new runtime results.

## P8.1 — Finish Steward lookup and protected audit

- **Status:** TODO.
- **Current evidence:** The dedicated lookup route is scaffolded in P7.1; the actual protected lookup/audit is unfinished until this milestone.
- **Objective:** Permit a legitimate narrow identity operation without granting the analytics agent PII access.
- **Deliverables:** Exact-subject lookup with purpose metadata, authorized principal mapping, protected audit and denied consumer paths.
- **Validation / Definition of Done:** Authorized lookup succeeds and is audited; other users are denied; logging and model egress contain no unnecessary contact PII; an operator/admin path is not disguised as a business lookup.

## P8.2 — Implement retention and deletion coordination

- **Status:** TODO.
- **Current evidence:** No operational privacy coordinator or retention job exists.
- **Objective:** Complete identity removal across declared copies without changing retained financial amounts.
- **Deliverables:** Per-copy inventory/progress; ACCESS_BLOCKED, PURGE_PENDING and VERIFIED_COMPLETE; idempotent resumable cleanup; distinct access-expiry and physical-purge policies.
- **Validation / Definition of Done:** Interrupted requests resume safely; outstanding copies/purge windows prevent VERIFIED_COMPLETE; masking/logical DELETE alone cannot prove purge; no table safety retention is shortened merely to make the demo fast.

## P8.3 — Verify suppression under replay, reindex and restore

- **Status:** TODO.
- **Current evidence:** Suppression state is introduced in P2.5; full cross-system replay evidence is pending.
- **Objective:** Prevent old source copies from re-publishing deleted identity information.
- **Deliverables:** Current suppression applied to backfill/replay, context rebuild and restore; retention policy long enough for remaining replayable source copies.
- **Validation / Definition of Done:** Inject protected canaries into supported copy locations, delete/anonymize, then replay/reindex/restore. Serving/context/cache must not re-expose them. Provider copies outside local control are never claimed deleted.

## P8.4 — Complete revocation and bypass testing

- **Status:** TODO.
- **Current evidence:** No actual multi-surface security suite has run.
- **Objective:** Validate authorization at engine, application, storage and context boundaries.
- **Deliverables:** Tests for direct SQL, alternate catalogs, direct storage paths, impersonation, metadata leaks, stale sessions/caches, prompt injection and SQL escape.
- **Validation / Definition of Done:** Zero successful violations in the defined suite; confirm revocation only once enforcement is applied; failed/partial policy publication fails closed. Do not claim universal safety or legal compliance from a finite suite.

## Phase exit gate

Access rights and PII lifecycle are verified across the exposed surfaces, not only at the UI; no successful violation remains in the defined adversarial suite.

For every milestone, capture the shared evidence bundle defined in the stack/rules
file and update this phase plus the roadmap index. Do not mark the whole phase DONE
while a mandatory milestone is BLOCKED, PARTIAL or IMPLEMENTED_UNVERIFIED.

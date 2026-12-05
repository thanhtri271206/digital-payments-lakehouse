# P7 — Complete the bounded analytics agent and application

[Roadmap and progress](../implementation_roadmap.md) · [Stack and rules](../stack_and_rules.md)

- **Status:** TODO — Django was selected in planning; no application or full agent is implemented.
- **Dependency:** P5 executable semantics and P6 context product; expand the live integration built in P3.5.
- **Previous gate mapping:** M6.
- **Relative effort:** Large.
- **Learn first:** Django auth/sessions, tool schemas, SQL AST validation, query budgets, bilingual interaction and external API failure handling.

Read milestones in ID order unless a dependency is explicitly stated otherwise.
Statuses record the planning baseline on 2026-12-03; they are not new runtime results.

## P7.1 — Build the authenticated Django application

- **Status:** TODO.
- **Current evidence:** The package entry point is a placeholder, not an application.
- **Objective:** Provide a minimal usable interface without a separate frontend/backend stack.
- **Deliverables:** Django 5.2 LTS login/logout, server-side sessions, agent UI, metric discovery, dedicated Steward route and operator-only administration; templates/minimal JavaScript.
- **Validation / Definition of Done:** Backend derives principal/role/scope from trusted authentication; no client/prompt field sets a SQL identity. Steward lookup is separate from model tools and does not make the Steward a global analyst.

## P7.2 — Implement bounded tools and SQL execution

- **Status:** TODO.
- **Current evidence:** No tool executor, SQL AST validator or scoped query service exists.
- **Objective:** Treat model suggestions as untrusted input while preserving useful flexible analysis.
- **Deliverables:** list_metrics, describe_metric, query_metric, query_reconciliation, retrieve_context and execute_scoped_sql; Pydantic arguments, SQLGlot/Trino validation, allowlists and engine budgets.
- **Validation / Definition of Done:** Reject DDL/DML/CALL, external/file readers, multiple statements, forbidden objects/functions and invalid joins. Validate outputs and enforce the common model/query/row/payload limits; direct engine grants still deny bypass attempts.

## P7.3 — Implement session context and bilingual behavior

- **Status:** TODO.
- **Current evidence:** VI/EN and session-only behavior are confirmed requirements, not current features.
- **Objective:** Support practical follow-up analysis without long-term or cross-user memory.
- **Deliverables:** Confirmed metric/filter/time/run context per session, explicit updates/clarification, unsupported-question abstention and VI/EN alias handling.
- **Validation / Definition of Done:** Reauthorize every request; isolate users; enforce 30-minute idle and 8-hour absolute session limits; version/scope changes cannot reuse stale results. Both languages map to the same executable meaning.

## P7.4 — Render evidence-backed answers and basic results

- **Status:** TODO.
- **Current evidence:** No result presentation is implemented.
- **Objective:** Make numerical outputs understandable and traceable.
- **Deliverables:** Authorized result tables, suitable basic charts, query IDs, filters, units, freshness, run/data/semantic versions, citations and provisional/final warnings.
- **Validation / Definition of Done:** Every reported number traces to tool output; charts cannot run extra unbudgeted queries; truncated results are identified; observed contribution is not described as proven causation.

## P7.5 — Handle API quota, latency and failure

- **Status:** TODO.
- **Current evidence:** User-reported Google free API access has not been probed in this repository session.
- **Objective:** Keep inference external but bounded and operationally independent of pipelines.
- **Deliverables:** Configured/pinned model integration via google-genai, manual dispatch, egress filtering, bounded retry, timeout/429 unavailable states, token/request ledger and resumable evaluation.
- **Validation / Definition of Done:** No raw contact PII/secrets in prompts, errors or tool results; quota exhaustion cannot fabricate an answer or halt ingestion/reconciliation; no silent paid fallback or billing change. Mocked responses do not count as real-model accuracy evidence.

## Phase exit gate

Operations and Finance have real-model evidence for correct scoped metric/SQL answers, session follow-ups, citations and explicit clarification/abstention.

For every milestone, capture the shared evidence bundle defined in the stack/rules
file and update this phase plus the roadmap index. Do not mark the whole phase DONE
while a mandatory milestone is BLOCKED, PARTIAL or IMPLEMENTED_UNVERIFIED.

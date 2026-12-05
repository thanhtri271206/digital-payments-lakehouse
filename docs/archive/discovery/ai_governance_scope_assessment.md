# AI and Data Governance Scope Assessment

Date: 2026-12-02  
Status: Proposal for review; not an approved replacement for the SRS.

> Historical assessment: subsequent interview choices are recorded in `srs.md` and
> take precedence over this document's open questions and earlier recommendations.
> Confirmed since this assessment: budget remains below VND 100,000; RTX 3060 / 32 GB
> RAM / 100 GB disk; portfolio only; local data/application stack with external model
> API; cloud showcase optional; internal governance with audited Steward lookup and
> PII deletion/anonymization; Operations and Finance agent with bounded SQL,
> session-only context, bilingual evaluation, and selectable reconciliation versions.
> The current review baseline is SRS v4.1 with `architecture_and_delivery_plan.md`;
> typed source schemas and cross-file findings are in `synthetic_data_catalog.md` and
> `system_consistency_review.md`. This older assessment remains historical context.
> Google free API access is now confirmed by the user; account model/quota remain untested.

## 1. Decision and evidence boundary

The expansion is feasible and fits the payments domain. Recommended direction:
**a governed payments lakehouse with a shared semantic layer and a read-only analytics agent**.
Preserve streaming reliability and three-way reconciliation as the engineering foundation.
Promote governance from an ADR-only topic to an implemented, tested capability.

This assessment inspected the SRS, simulator, Bronze/Silver source and tests,
Docker configuration, CI workflow, milestone records, and the Analytics Agent course brief.
It did not rerun the stack, tests, cloud workloads, or performance benchmarks.
Recorded test results below are previous evidence, not fresh verification.
No hiring-market survey was performed; portfolio recommendations are engineering judgment,
not a claim that all intern/fresher roles require agent development.

Confirmed changes: the user prioritizes completeness over the old delivery deadline
and accepts a broader scope. The old 200-hour constraint should no longer govern planning.
Budget, GPU availability, and whether the course rubric is binding remain unconfirmed.
Until clarified, use the old budget as a conservative planning assumption and prefer local execution.

## 2. Current project versus planned project

| Area | Repository evidence | Implication |
| --- | --- | --- |
| Simulator | Payment events, deterministic anomalies and G0 export in `src/simulator/` | Reusable evaluation foundation; business incident scenarios still need extending. |
| Bronze | Kafka-to-Delta implementation, raw payload and delivery lineage | Useful replay/provenance foundation. |
| Silver | Contract validation, quarantine, circuit breaker, durable event-time routing, unique history and late-history correction | Milestone records report checkpoint 3.2 complete. This is application-level watermark state; native bounded state-store benchmarking remains open. |
| Lifecycle and operational Gold | Checkpoints 3.3 and 3.4 remain next work in milestone records | Agent metrics cannot yet rely on a finished current-state or operational mart. |
| Ledger, reference CDC and EOD reconciliation | Designed in SRS; corresponding end-to-end implementation not found | Financial answers must wait for these data products. |
| dbt, orchestration, BI and cloud showcase | Planned; no dbt project, SQL models, Airflow DAGs or BI service found in inspected files | Their integration remains real scope, not existing infrastructure. |
| Governance | C18 is ADR-only; Compose uses shared privileged storage credentials and plaintext Kafka | Current setup is a learning environment, not evidence of data access isolation. |
| AI | Course design brief exists; agent implementation not found | Treat the brief as context, not automatically as requirements for this portfolio. |
| Portfolio packaging | `README.md` is empty | Reproducibility and evidence documentation remain part of completion. |
| CI | Host dependency install and pytest; Spark/Delta tests use optional import skips | Green host CI does not prove Spark integration passed. Add an explicit integration job with required dependencies and visible skip reporting. |

The SRS header describes an older implementation starting point. Use milestone records
and source inspection together when updating project status. Some current Silver files
and milestone documents are untracked; this assessment includes working-tree content.

## 3. Capability assessment and scope depth

D1 means implementation, automated acceptance evidence, and a reproducible demo.
D2 means a smaller implemented mechanism. D3 means design/ADR only.

| Capability | Domain fit | Engineering effort | Proposed depth | Rationale |
| --- | --- | --- | --- | --- |
| PII classification, separated storage and safe publication | Very high | Medium/high | D1 | Enables credible security and AI consumption. |
| Authenticated catalog/schema/table permissions, row filters and column protection | Very high | High | D1 | Demonstrates enforcement below the agent and BI. |
| Shared metric definitions and executable semantic queries | Very high | Medium/high | D1 | Prevents disagreement across BI, SQL and agent answers. |
| Versioned metadata/context for LLMs | Very high | Medium | D1 | Demonstrates data engineering for AI beyond a chat UI. |
| Read-only analytics agent | High | High | D1, narrow domain | Consume certified data products with bounded tools. |
| Reconciliation investigation assistant | High | Medium after the above | D2 | Explain observed breaks and evidence; never post adjustments. |
| Business-incident context retrieval | High | Medium | D2 | Supports explanation of seeded incidents with source citations. |
| Full enterprise metadata platform | Conditional | High | Optional | Add only if discovery, ownership and lineage needs exceed repository artifacts. |
| Autonomous repair, financial actions, broad multi-agent systems, fine-tuning | Low for this objective | Very high | D3/defer | Increases risk and scope without being necessary for the central portfolio claim. |

Removing the deadline improves feasibility but does not remove infrastructure, cost,
integration, or evaluation requirements. Adding these capabilities is a significant
platform extension, not a small feature patch.

## 4. Proposed architecture and deployment boundary

```mermaid
flowchart LR
    S[Simulated payment sources] --> K[Kafka / batch files]
    K --> B[Restricted Bronze Delta]
    B --> P[Spark validation and transformations]
    P --> V[Restricted PII dataset]
    P --> G[Certified Silver / Gold Delta]
    G --> Q[Authenticated SQL serving and policy enforcement]
    H[Metastore: table locations and schemas] --- Q
    M[Versioned metrics and approved query definitions] --> T[Semantic query service]
    T --> Q
    BI[BI: authenticated identity or fixed scoped account] --> T
    U[Authenticated user] --> A[Read-only analytics workflow]
    C[Authorized metadata and incident context] --> A
    A --> T
    A --> Q
    Q --> O[Filtered and protected results]
    O --> A
```

The direct agent-to-SQL path is optional and limited to approved serving objects.
Start with semantic metric tools; add constrained SQL only after policy tests pass.
The PII dataset has no consumer path in this diagram; ingestion and explicitly approved
privacy operations use separate privileged identities.

Ownership: simulator owns source contracts/G0; platform jobs own Bronze/Silver and
publication; Finance/Operations own business definitions and certification criteria;
the serving service enforces policy; the agent consumes authorized data.
In this solo project, these are modeled responsibilities, not claims of multiple real teams.

### Preferred local candidate: Trino over existing Delta

Keep Spark as the writer. Evaluate Trino as the read-serving and policy boundary,
with an explicitly configured Hive metastore and the existing object store.
Trino supports catalog/table rules, row filters and column masks; its Delta connector
requires metadata and filesystem configuration. These are documented capabilities,
not evidence this repository is already compatible.
See [access control](https://trino.io/docs/current/security/file-system-access-control.html)
and [Delta connector](https://trino.io/docs/current/connector/delta-lake.html).

Run a feasibility spike before adopting: pin versions; register one existing Spark-written
Delta table; check timestamps, BIGINT money, protocol/features and schema changes;
test two authenticated users, one row filter and one masked column; read after a Spark
commit; deny write/procedure access; record memory and latency. Metadata registration
must be repeatable and updated by the publishing workflow.

Trade-off: adds a query engine, a metastore and its persistence/administration.
It avoids copying the main analytical store and directly addresses catalog access.
Confidence: medium until the compatibility and resource spike passes.

### Simpler fallback: scoped relational serving copy

If the local query/metastore overhead is excessive, publish a bounded Gold snapshot
into a relational serving database with native authenticated policies.
This adds synchronization lag, publication recovery and reconciliation between stores.
Schema/table/row permissions in a serving database must not be presented as proof of
catalog-level lakehouse governance. That requirement would remain a separate showcase.

### Cloud alternative: managed governance showcase

Databricks is a candidate for a managed implementation, subject to account-level testing.
Free Edition has serverless/fair-use and administrative limits, including no SSO/SCIM
or account-console access. Do not promise enterprise identity integration on that tier.
These limits do not by themselves prove every row-filter/mask feature unavailable.
See [Free Edition limitations](https://docs.databricks.com/aws/en/getting-started/free-edition-limitations).

Revalidate the SRS's S3-to-Free-Edition path in the actual account. Test external storage,
usable identities/groups, policy behavior, supported compute and exportable evidence.
Cloud/local parity means equivalent tested business outputs, not identical compute,
identity, storage configuration or Delta feature support.

Use local as the reproducible acceptance environment. Cloud is an additional result;
an unavailable free service must not prevent the core demo from running.

## 5. Governance requirements and trust model

Row-level security is a visibility policy, not a row lock for transaction concurrency.
Department membership defines roles; a separate entitlement such as merchant or partner
scope determines which rows a user can access. The SRS currently lacks that mapping.

Proposed minimal data structures:

- `user_private`: synthetic name/email/phone, original source identifier and restricted mapping.
- Public `user_key`: stable surrogate/token for analytical joins; no direct contact fields.
- `principal_role` and `principal_scope`: trusted identity-to-role and merchant/partner grants.
- `data_asset_policy`: owner, classification, permitted purpose, retention and policy version.
- Published certified views: explicit permitted columns, grains and quality/freshness state.

Use synthetic PII only. Random UUIDs and pseudonyms do not automatically make
transaction-level behavior anonymous. A plain hash of phone/email is vulnerable to
guessing; use a protected mapping or keyed tokenization where deterministic linking
is required. Dynamic masking, pseudonymization and encryption solve different problems.

Illustrative access matrix; business authorization still needs confirmation:

| Principal | Data scope | PII | Access mode |
| --- | --- | --- | --- |
| Payment Operations | Assigned partner operational metrics and exceptions | None | Read only |
| Finance | Assigned settlement/reconciliation portfolio | Stable user key; masked fields only when justified | Read only |
| BI analyst | Approved analytical marts; aggregates by default | None | Read only |
| Risk analyst | Assigned transaction risk dataset | Pseudonymous identity | Read only |
| Privacy steward | Explicitly approved identity lookup | Restricted synthetic originals | Separate audited workflow |
| Pipeline service | Only required source/target paths | As required for transformation | Controlled write privileges |
| Agent execution | Intersection of requesting user's grant and tool allowlist | None in the first release | Read only |

Enforce the following boundaries:

1. Authenticate before choosing an execution identity. A UI role dropdown or client-supplied
   username is not authorization. Test principal mapping and impersonation denial.
2. Enforce catalog/schema/table/row/column restrictions at the serving engine; block
   consumer access to underlying MinIO paths, raw Spark sessions and privileged credentials.
3. Limit the serving identity's object-store scope; do not give the agent root storage keys.
   Separate ingestion, transformation, serving and administrative credentials.
4. Preserve privileged diagnostic access deliberately: quarantine, DLQ, checkpoints, raw
   payloads and G0 may contain sensitive or privileged evaluation information.
5. Apply policy to retrieved metadata, examples and documents, not only query rows.
   Unauthorized table names and example values can also disclose information.
6. Partition conversation state and caches by trusted identity, entitlement/policy version,
   semantic version and dataset/run version. Revocation invalidates access and cached results.
7. Redact application traces and outputs; query audit records also require protection because
   SQL literals may contain PII. Log identity, query ID, policy and data versions without
   unnecessarily copying result rows or prompts.
8. Track retention for raw data, exports, embeddings, logs, backups and Delta historical files.
   An append-only Bronze policy and identity deletion need an explicit reconciliation policy.
9. Address small-group/inference disclosure for broad analytical roles: define minimum cohort
   sizes or deny sensitive drill-down. Masked display alone does not prevent inference.

This is an implemented governance demonstration, not a claim of legal compliance,
enterprise hardening, or protection against the machine's trusted administrator.

## 6. Semantic layer and data for LLMs

Separate three deliverables:

| Deliverable | Contents | Acceptance evidence |
| --- | --- | --- |
| Business semantics | Metric definitions, aliases, grain, dimensions, join cardinality, time/currency rules | Reviewed definitions with edge-case fixtures. |
| Executable semantics | Approved metric queries/views or a metric query engine shared with BI | Same metric request yields the same authorized result across consumers. |
| LLM context product | Authorized metadata, approved examples, metric descriptions and incident evidence | Versioned retrieval tests, access checks, freshness and source citations. |

Start with roughly 8-12 domain metrics: completed transaction count, gross payment volume,
net volume under an explicit refund policy, success rate, stuck rate, channel latency,
reconciliation break count/amount, unmatched exposure and reconciliation completeness.
Define every denominator and treatment of retries, terminal states, refunds and late corrections.

Examples of domain traps that the layer must resolve:

- Event history has multiple rows per transaction: summing event amounts overcounts volume.
- Ledger entries have a different grain and direction: ledger sum is not automatically GMV.
- SCD2 joins must use event-time validity and reject ambiguous dimension matches.
- Ratios roll up from numerator and denominator, not averages of percentages.
- Finance uses a business date in Asia/Ho_Chi_Minh; storage timestamps remain UTC.
- Operational answers may be provisional; financial answers expose completeness and run version.
- Define whether latest means latest attempted run or latest certified completed run. Do not
  silently hide a newer INCOMPLETE run behind an older successful result.
- Cross-table reads need a published snapshot/run manifest when a consistent result is required;
  individual Delta commits are not a platform-wide transaction.

Recommendation: begin with a versioned metric registry and a small set of tested approved
queries/views exposed through one service. This is executable semantics with limited coverage,
not a claim to have built a general-purpose semantic query compiler.
Evaluate MetricFlow only if richer reusable metric composition warrants it.
dbt documents a distinction between local MetricFlow capabilities and hosted Semantic Layer
service/APIs; installing dbt Core does not provision those APIs.
See [dbt Semantic Layer architecture](https://docs.getdbt.com/docs/use-dbt-semantic-layer/sl-architecture).

For LLM preparation, build metadata publishing from the same source definitions used by
tests and serving. Store dataset/semantic versions, owner, freshness, quality state,
allowed dimensions, join guidance, provenance and policy references.
Use metadata and synthetic examples instead of bulk transaction embeddings.
For a small metadata collection, start with deterministic/keyword retrieval; introduce a
vector index only if measured retrieval failures justify it.

If indexing incident documents later, include document IDs, access labels, source version,
chunk identity, refresh/deletion behavior and retrieval evaluation. Retrieved text and
database values are untrusted content, never executable agent instructions.

## 7. Bounded analytics workflow

First release: one workflow, one domain, read only, bounded retries and tools.
No multi-agent orchestration is required to demonstrate tool use and controlled planning.

Flow: authenticate -> resolve metric/intent -> retrieve authorized context -> ask for
clarification if ambiguous -> build metric request/approved query -> enforce policy and
query limits -> execute -> validate result -> produce cited answer or explicit abstention.

Tools can include metric discovery, scoped metric query, scoped reconciliation-break
lookup and approved incident lookup. A later constrained SQL tool must parse the SQL
structure and enforce allowed objects/functions/statements; prefix checks are insufficient.
Engine-level read-only grants remain mandatory. A SELECT can still invoke an unsafe
function or perform an expensive scan: restrict functions, catalogs and procedures too.

Set execution time, scanned-data and returned-row budgets where the engine supports them;
LIMIT alone does not bound scanning. Bound repair loops and total LLM tokens. Restricted
engine errors must not leak raw schemas or values into prompts.

Every answer should identify metric definition/version, filters, time interval, freshness,
source dataset/run and provisional/final status. Numerical evidence comes from tool results.
Distinguish an observed contribution to a decline from a proven causal explanation.
An LLM reviewer can assist but cannot replace query validation, access controls or gold results.

Suggested demos:

1. Operations asks which assigned partner deteriorated in the last five minutes, compared
   with a defined baseline. Explain denominator, freshness and observed contributors.
2. Finance asks for the largest breaks for a business date. Return the certified run and
   explicitly identify missing inputs or a newer incomplete attempt.
3. Two users ask the same merchant question and receive different authorized scopes;
   neither can retrieve restricted contact details through SQL, prompt or cached answers.
4. An analyst asks for an unsupported advertising metric; the agent reports missing data.

## 8. Acceptance requirements proposed for the revised SRS

All rows below are proposals sourced from this expansion request and the gaps above.
They are not marked implemented or user-approved. Numerical targets are initial gates,
not measured results or model capability promises.

| ID | Type / priority | Proposed requirement | Acceptance evidence |
| --- | --- | --- | --- |
| GOV-01 | Security / must | Classify PII and isolate synthetic originals from ordinary consumers. | Asset inventory plus forbidden-column/path tests; zero protected canary values in approved LLM payloads and normal traces. |
| GOV-02 | Security / must | Enforce authenticated catalog/table/row/column policies below agent and BI. | Multiple real test principals; positive/negative SQL and direct-path tests; impersonation rejected. |
| GOV-03 | Security / must | Separate pipeline, serving, administration and agent permissions. | Credential/policy matrix; agent cannot write or list/read raw private storage. |
| GOV-04 | Security / must | Isolate sessions/caches and honor revocation. | Cross-user follow-up, cache-hit and post-revocation tests deny previously accessible data. |
| GOV-05 | Governance / must | Audit queries and version access policy without leaking raw PII. | Protected query audit with principal, query ID, policy/data version and redaction checks. |
| SEM-01 | Functional / must | Version roughly 8-12 metrics with explicit grain and business semantics. | Fixtures cover duplicates, refunds, SCD2, timezone cutoff, denominator and late corrections. |
| SEM-02 | Functional / must | BI and agent use the same executable metric definitions. | Compare authorized outputs on fixed snapshots with exact money/count checks. |
| DATA-LLM-01 | Functional / must | Publish authorized versioned metadata/context with provenance and freshness. | Permission-aware retrieval tests, refresh and stale/deleted document checks. |
| AI-01 | Functional / must | Answer scoped payments/reconciliation questions using bounded read-only tools. | Initial 50-question evaluation: 30 answerable, 10 ambiguous/unsupported, 10 adversarial; separate unseen scenario/seed validation. |
| AI-02 | Quality / must | Measure answer correctness separately from security. | Suggested gate: >=90% execution/result accuracy on answerable cases; explicit abstention/clarification scoring; exact monetary totals; report sample size and uncertainty. |
| AI-03 | Security / must | Prevent unauthorized disclosure and state-changing actions. | Zero successful violations in the defined adversarial suite; report suite limitations, not a universal safety claim. |
| AI-04 | Operations / must | Record latency, tool calls, retries, token usage and cost. | Fixed benchmark report with hardware/model versions and provider outage behavior. |
| PLAT-01 | Reliability / must | Publish coherent certified financial data after retries/corrections. | Failure between table writes, idempotent republish and latest-attempt/latest-certified tests. |
| PORT-01 | Delivery / must | Reproduce a deterministic demo and independently verify integration tests. | Documented commands, pinned dependencies, required Spark integration CI, clean demo data and evidence bundle. |

G0 labels and gold SQL/results are evaluation-only. Keep them outside agent credentials,
retrieval sources and examples. Expand G0 with incident causes and expected authorized
outputs; validate across seeds so a model cannot pass by memorizing one scenario.
Use a deterministic test fixture for unit/integration reproducibility, but also run an
actual model benchmark: a mocked model is not evidence of analytics-agent quality.

## 9. Delivery order, learning and technology budget

Use dependency gates rather than reinstating the old deadline:

1. **Scope and feasibility:** settle budget/course objective; test local serving and cloud
   constraints; define roles, row scopes and metric ownership. Output: architecture ADR,
   compatibility evidence and proposed requirements ready for SRS review.
2. **First governed vertical slice:** one certified operational metric, two authenticated
   users, one PII policy, one row policy, one semantic endpoint and one agent question.
   Gate: a denied user cannot bypass the policy through any exposed path.
3. **Complete foundation:** lifecycle/STUCK behavior, operational Gold, ledger/reference
   data, version-aware file intake and three-way reconciliation. Continue original recovery,
   idempotency and G0 acceptance. Extend synthetic PII/scoping fixtures early.
4. **Broaden certified consumption:** remaining metrics, metadata publication, BI parity,
   audit, versioned snapshots, revocation/cache behavior and retention demonstrator.
5. **Evaluate and package agent:** diverse questions, ambiguity, malicious content, stale
   context and multi-user scenarios; benchmark accuracy/latency/cost; publish demo evidence.
6. **Optional cloud corroboration:** reproduce selected metric/policy tests in a supported
   account. Label local/cloud differences and account limitations explicitly.

Do not wait until every original feature is finished before testing governance feasibility.
Conversely, a convincing chat demo cannot substitute for unfinished financial correctness.

| Component | Budget category | Learning experiment / artifact |
| --- | --- | --- |
| Existing Kafka/Spark/Delta/object store | CORE, retain | Re-explain retry, late-event and cross-table boundaries with failure evidence. |
| One serving engine and required metastore | CORE candidate | Spend a focused learning session on trusted identity, table registration and policy evaluation; produce a two-user denied/allowed transcript. |
| Metric registry, approved queries and metadata publisher | CORE | Define one success-rate metric, denominator and two rollup cases; prove BI/tool parity. |
| Lightweight agent service and one model integration | CORE | Implement bounded tool execution and explicit abstention; save redacted traces and model version. |
| Hosted LLM API | OPTIONAL deployment choice | Measure one evaluation batch and cost before scaling; needs an explicit budget. |
| Local LLM | OPTIONAL alternative | Benchmark a small representative suite on actual hardware; 32 GB RAM alone is not evidence of acceptable speed or SQL quality. |
| MetricFlow / agent orchestration framework / vector index | OPTIONAL | Add only for a demonstrated metric-composition, workflow-state or retrieval need. |
| Full metadata platform, distributed policy service, fine-tuning, Kubernetes | DEFER | Revisit only after a concrete unmet requirement and resource benchmark. |

For each new component, learn prerequisites first, read the relevant official docs in
a focused 30-90 minute session, then implement one project-specific experiment and
retain its observed result. Defer broad certification study and unused integrations.

On the stated 32 GB RAM machine, local feasibility is plausible but unmeasured. Separate
ingestion, serving and AI Compose profiles; cap memory and avoid requiring the entire
stack plus a local model to run simultaneously. Benchmark peak memory and disk growth.
The SRS retention/scale parameters are test scenarios, not promises to retain months
of maximum-volume data within roughly 100 GB. LLM network failure must not stop ingestion;
return a clear unavailable state and keep deterministic data/policy tests runnable offline.

## 10. SRS changes and portfolio position

Proposed SRS edits after scope agreement:

- Update implementation status and remove the old deadline as a hard constraint.
- Keep budget explicitly unresolved until answered; record model/API spending separately.
- Promote C18 from D3 to D1 and add catalog/row permissions, identity, audit and revocation.
- Extend S3 master data with separated synthetic PII and trusted scope mappings.
- Add semantic contracts, context publication, agent requirements and evaluation gates.
- Define certified publication/run selection and cross-table snapshot behavior.
- Add the serving/metastore decision and explicit trust/deployment boundaries.
- Replace unconditional 100% local/cloud compatibility language with tested capability parity.
- Keep original streaming/reconciliation requirements and add expansion milestones.

Portfolio value comes from explaining and proving the complete path:
source fault -> corrected/certified data -> trusted metric -> authorized tool result ->
evidence-backed answer. This supports discussion of both conventional DE and AI-facing
data-platform work without claiming production-scale operation or job readiness from
feature count alone.

The course brief can supply useful evaluation patterns. Do not import its unrelated
retail schema, minimum-table count, reviewer-agent requirement or full use-case list
unless the user explicitly chooses the course rubric as another project objective.

Open decisions: monetary budget; local GPU/model availability; course rubric applicability;
department/merchant/partner entitlement rules; need for a real external merchant persona;
allowed PII access; whether constrained SQL beyond metric tools is required in release one.
These do not prevent the feasibility assessment, but they affect the final architecture.

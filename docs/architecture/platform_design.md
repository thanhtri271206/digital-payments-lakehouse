# Architecture and Delivery Plan

Status: proposed design for SRS v4.1 review.  
Date: 2026-12-02.  
Requirements authority: [SRS](../requirements/srs.md). Interview answers are confirmed scope;
technology choices and acceptance targets here are proposals, not measured results.
Source schemas: [Synthetic Data Catalog](../data/synthetic_data_catalog.md).
Cross-file findings: [System Consistency Review](../reviews/system_consistency_review.md).
Detailed execution order/status: [Implementation Roadmap](../planning/implementation_roadmap.md).
Selected technology and shared acceptance rules: [Stack and Rules](../planning/stack_and_rules.md).
The user selected Django 5.2 LTS for the unified agent/Steward application. The original
M0–M8 tables below remain architecture-level gates; P0–P9 phase documents own the
milestone execution detail. Selected technologies still require runtime compatibility
evidence; no deployment or test result is implied by writing the plan.

## 1. Objective and current state

Build a governed payments data platform consumed by BI and a bounded analytics agent.
The platform runs locally; model inference uses the user's existing free Google API.
Cloud migration is a design requirement; a running cloud deployment is optional.
Budget remains below VND 100,000 total. No deadline or recurring budget is assumed.

Reuse the simulator, Bronze ingestion, Silver validation/routing and existing evidence.
Milestone records describe checkpoint 3.2 completion; this planning session did not
rerun its tests. Current-state lifecycle/STUCK, operational Gold, ledger/reference
sources, reconciliation, orchestration and serving still need completion.
Do not claim the current repository already has the architecture described below.

## 2. Context and trust boundaries

```mermaid
flowchart LR
    SRC[Source simulators] --> DP[Local data platform]
    OPS[Operations user] --> APP[Authenticated analytics application]
    FIN[Finance user] --> APP
    BI[Authenticated BI users] --> DP
    STEW[Privacy Steward] --> PRIV[Separate audited identity lookup]
    APP --> DP
    PRIV --> DP
    APP --> E[Outbound context filter]
    E --> API[External Google model API]
    DP --> AUD[Protected local audit and evidence]
    EV[Isolated evaluation runner] --> DP
    EV --> APP
```

Only filtered synthetic context crosses the external model boundary. Identity lookup
never invokes the model. End users are untrusted; administrative services and the host
administrator are trusted. This is not a production compliance certification.
Evaluation credentials can read G0/gold answers; consumer credentials cannot.

## 3. Component architecture and data movement

```mermaid
flowchart TB
    SIM[Simulator: events, ledger, dimensions, CSV] --> K[Kafka]
    SIM --> FILE[Versioned external files]
    K --> SP[Spark ingestion and validation]
    FILE --> SP
    SP --> BR[Restricted Bronze Delta]
    BR --> TR[Spark transformations / dbt execution]
    TR --> SG[Silver and Gold Delta on object storage]
    TR --> MAN[Certified run manifest and publication pointer]
    ORCH[Airflow: jobs, completeness, retry] --> SP
    ORCH --> TR
    REG[Versioned metric registry] --> SQL[Approved SQL/views]
    REG --> META[Metadata publisher]
    SQL --> Q[Trino: authenticated query and policy boundary]
    HMS[Hive Metastore: table metadata] --- Q
    SG --> Q
    MAN --> Q
    SUP[Superset: scoped BI identity] --> Q
    APP[Python application: scoped metric and SQL tools] --> Q
    META --> IDX[Local authorized context index]
    DOC[Synthetic runbooks and incidents] --> ING[Document ingestion]
    ING --> IDX
    IDX --> APP
    APP --> OUT[Egress validation]
    OUT --> GEM[Google model API]
    PII[Restricted identity dataset] --> LOOK[Steward lookup service]
    REQ[Privacy requests and suppression] --> TR
    REQ --> ING
    REQ --> LOOK
```

### Interfaces and ownership

| Interface | Contract / owner | Failure boundary |
| --- | --- | --- |
| Simulator -> Kafka | Versioned JSON and event/delivery identifiers; simulator owns source behavior | At-least-once input; downstream idempotency |
| Simulator -> batch landing | File ID, checksum, source date and correction version | Ambiguous versions become exceptions; do not overwrite originals silently |
| Spark -> Delta | Typed contracts and delivery lineage; platform owns Silver correctness | Retry per sink; no cross-table atomicity claim |
| dbt -> Spark execution | Isolated writer path with pinned adapter/runtime; platform owns transformations | Requires an explicitly tested SQL execution endpoint, not just a dbt package install |
| Publisher -> serving | Snapshot/run manifest, schemas, location registration, quality state | Publish pointer last; failed runs stay unpublished |
| SQL engine -> storage | Read-only serving storage identity for allowed analytical paths | Storage permissions restrict bypass; engine controls user-visible rows/columns |
| Registry -> views/context | Metric ID/version, SQL/view definitions, aliases and joins | One executable definition source; generated artifact drift fails CI |
| Application/BI -> SQL engine | Authenticated principal mapping, query ID, fixed allowlist | Engine authorization independent of model-generated SQL |
| Document ingress -> index | Stable source/chunk ID, hash/version, access and availability labels | Idempotent refresh; deletions remove indexed/cached copies |
| Application -> model | Validated tool declarations, synthetic authorized context and bounded result summaries | No arbitrary execution, PII originals or raw exception dumps |

Finance/Operations own modeled business definitions. Platform code owns enforcement
and publication. These are responsibilities represented in a solo project, not actual
organizational teams. A separate model reviewer is not required.

## 4. Technology decisions and alternatives

| Category | Proposed choice | Alternative / trade-off | Confidence and gate |
| --- | --- | --- | --- |
| Ingestion/processing | Retain Kafka, Spark and Delta | Replacing the core discards useful evidence without a new requirement | High for retention; current-state/recovery remains unfinished |
| Local object storage | Retain current S3-compatible service after compatibility review | Do not assume the image's name proves version/support/security properties | Verify actual image/version, persistence, credentials and S3 operations at M0 |
| SQL serving/governance | Single-node Trino, Hive Metastore, persistent metadata backing | A relational Gold serving copy is simpler but adds synchronization and does not prove lakehouse catalog security | Medium; Delta protocol, metastore, auth, policies and memory spike |
| Transform execution | Keep Spark writer and dbt-spark baseline | dbt-trino changes the transformation execution path and adds another Delta writer | Medium; evaluate Spark Thrift endpoint/profile and shared metadata, without exposing it to consumers |
| Orchestration | Airflow, local profile with simple executor | Shell orchestration is smaller but weakens the existing EOD/grace-period learning objective | Retain baseline; measure total process footprint |
| BI | Superset, authenticated/scoped Trino identity | Metabase remains viable with individually scoped connections, but per-user policy propagation must be demonstrated for the chosen edition/configuration | Medium; Superset delegation/cache tests mandatory |
| Semantic layer | Versioned registry -> approved SQL/views -> thin tool API | MetricFlow/hosted semantic API can add composition but is not required for twelve bounded domain metrics | High for scope; do not claim a universal metric compiler |
| Retrieval | Local lexical/tag index with metadata policy filtering | Embeddings/vector DB only if measured retrieval quality is inadequate | High for small corpus; retrieval gate determines adequacy |
| Agent | Bounded Python state machine and manual tool dispatch | An agent framework can help durable branching, but adds no requirement by itself | High for scope; implementation choice remains replaceable |
| Application | Django 5.2 LTS with built-in auth, database sessions and templates | FastAPI + Streamlit was considered; the user chose a unified Django application | Selected; no application implementation yet |
| Model integration | Google Gen AI SDK, configured Gemini Developer API model | Local inference is outside required baseline; paid fallback not authorized | User confirmed Google free API; actual model and quota unverified |
| Metadata/audit persistence | Lightweight local persistent DB/files with explicit schemas; reuse PostgreSQL infrastructure where appropriate | A full catalog/policy platform adds services and operational work | Final persistence split at M0; no cross-application superuser |

Context7 was used to check Trino policies, Superset Trino identity support and Google SDK
manual tool dispatch. Capability documentation is not a passing integration test.

References:

- [Trino file-based access control](https://trino.io/docs/current/security/file-system-access-control.html)
- [Trino Delta connector](https://trino.io/docs/current/connector/delta-lake.html)
- [Superset Trino engine implementation](https://github.com/apache/superset/blob/master/superset/db_engine_specs/trino.py)
- [Google Gen AI SDK](https://github.com/googleapis/python-genai)

## 5. Proposed ADRs

### ADR-01: Separate data correctness, authorization and language generation

Context: generated SQL can be plausible but incorrect, and prompts cannot enforce rights.
Decision: deterministic transforms/semantic definitions compute results; SQL serving
enforces rights; model tools explain/query only within a bounded interface.
Rejected as baseline: direct model access to raw Spark, root storage keys or arbitrary SQL.
Consequence: more integration work, but each boundary has independent acceptance evidence.

### ADR-02: Keep Delta and add a serving boundary rather than replacing the lakehouse

Context: catalog/row/column permissions are not provided by the existing path-based setup.
Decision: evaluate Trino plus a real metastore; keep Spark as data writer.
Alternative: publish a relational serving snapshot, explicitly downgrading the claim of
catalog-level lakehouse governance if chosen. Do not silently make that substitution.
Consequence: metadata registration, protocol compatibility and memory become M0 gates.

### ADR-03: Business versions survive storage maintenance

Context: old reconciliation reports must remain selectable after corrected files arrive.
Decision: immutable result snapshots plus run manifests; default to latest certified
publication while exposing latest attempt status. Store compatible metric/dimension
metadata for each retained run. This is run-level reproducibility, not bitemporal modeling.
Consequence: snapshot retention/storage and privacy lifecycle need explicit policies.

### ADR-04: Separate identity lifecycle from financial facts

Context: append-only financial history conflicts with storing identity attributes forever.
Decision: keep contact attributes in restricted identity data; maintain minimal protected
suppression state; deletion changes identity copies and links without silently changing money.
Unexpected PII in raw files triggers audited restricted handling/purge, not perpetual raw retention.
Consequence: replay checks suppression before publishing and deletion completion is multi-stage.

### ADR-05: Use the existing free model API with an explicit external boundary

Context: the user chose API inference and has Google free API access.
Decision: server-side SDK integration, manual tool validation, bounded requests and resumable
evaluation. Do not bind the SRS to an untested model ID or promise a fixed daily quota.
Consequence: demo needs internet/quota; external failure does not block ingestion/reconciliation.

## 6. Identity and BI behavior

Bootstrap individual demonstration principals: ops_a, ops_b, finance_a, finance_b,
analyst, risk_analyst and privacy_steward. Grant no implicit global scope. Include users
with the same role but disjoint partner assignments to demonstrate actual row isolation.

Proposed initial authentication is local managed credentials with hashed passwords and
server-side sessions using maintained authentication facilities. Enterprise SSO is out
of scope. Protect service connections and authenticate at the SQL endpoint; a trusted
backend may delegate only to explicitly allowed consumer identities. The application
must never accept a requested SQL identity from model arguments or a browser field.
No wildcard impersonation of administrators, pipeline users or the Steward.

Superset must preserve the effective viewer identity when building Trino connections.
Authentication and authorized impersonation must agree with the engine's principal map.
Merely checking an impersonation checkbox is not evidence. Test queries through dashboard,
SQL exploration and direct permitted SQL clients; denied SQL is denied at the engine.
Disable shared result caches initially; enable only after principal/policy/run partitioning
is proven. A screenshot of a filtered chart cannot substitute for engine audit evidence.

Treat internal source/writer/admin endpoints as privileged, unexposed surfaces.
Protect metadata visibility and alternate catalogs as well as SELECT result rows.
Separate read-only scoped storage credentials for serving and indexing. Keep customer
contact data out of generic metadata samples and model-facing descriptions.

## 7. Logical data additions

| Entity | Grain / key | Relationships and history |
| --- | --- | --- |
| user_private | One protected identity / source_subject_id | user_id maps to user_profiles; serving user_key aliases the existing analytical user_id; no model access |
| principal_role | One role grant / principal + role | Managed configuration, policy version and active state |
| principal_scope | One scope grant / principal + scope type + scope ID | Partner/merchant scope; revoke explicitly; historical audit separate |
| asset_policy | One asset policy version / asset ID + policy version | Owner, classification, allowed purpose and retention |
| run_manifest | One reconciliation publication / run ID | Input versions, snapshots, code/semantic versions, status and published timestamp |
| publication_pointer | One current pointer / product + business date | Moves only after a consistent run is publishable; retry-safe compare/version check |
| metric_definition | One definition version / metric ID + version | Grain, formula, unit/time, aliases, allowed dimensions and quality checks |
| context_document/chunk | One source version/chunk / source ID + version + chunk ID | Hash, labels, event/effective/available timestamps, deletion state |
| privacy_request | One request / request ID | Subject, lifecycle state, per-copy progress, verification evidence |
| suppression_state | Minimal restricted subject lookup token | Lifetime covers replayable sources; not an unrestricted deleted-user directory |
| audit_event | One protected event / audit ID | Principal, action/query ID, policy/run version; avoid raw values |
| evaluation_case/run | One hidden case or execution | Never reachable from consumer or retrieval identities |

Payment facts retain transaction grain. Ledger facts retain entry grain. Reconciliation
exceptions use explicit exception-group grain: do not treat an orphan statement row as
a ledger payment. Matching by composite keys requires exactly one candidate; ambiguous
candidates become exceptions. Bank/partner amount comparison must identify gross, fee
and net basis before classifying a mismatch; never compare unrelated financial measures.

Break amount is not a single unrestricted SUM: missing-source exposure uses expected
ledger principal, mismatch uses absolute expected-vs-actual difference on an agreed basis,
orphan uses external amount, duplicate uses excess occurrence amount. Report by break type
and currency; overlapping exception exposure must not be described as unique total loss.

## 8. Failure, replay and operations design

| Flow | Normal path | Failure / recovery / correctness |
| --- | --- | --- |
| Payment ingestion | Kafka -> immutable non-contact Bronze -> typed validated data | Preserve delivery coordinates; checkpoint lineage; quarantine poison records before failing the circuit breaker; replay cannot multiply money |
| Silver current/history | Durable routing/history then ranked current state | Freeze retry policy per batch; terminal conflict exception; lower-rank events do not reset STUCK; no false claim of native bounded state-store completion |
| Batch intake | File checksum/version -> completeness -> run | Duplicate same version ignored idempotently; corrected version makes new run; missing source remains INCOMPLETE through grace period |
| Financial publication | Build outputs -> quality checks -> manifest/pointer | Failure between writes leaves unpublished artifacts; retry by stable run ID, do not move pointer until verified; old run remains selectable |
| Metadata registration | Idempotent table/schema publication | Missing registration blocks serving publication; retry safely; no accidental exposure through new catalog aliases |
| Document index | Validate -> classify -> chunk -> publish authorized index version | Stable hash/chunk keys; interrupted refresh does not publish half an index; delete invalidates retrieval/cache; respect available_at |
| Agent | Validate tools -> scoped query -> safe result -> cited answer | Reject unsafe SQL; one bounded repair; API 429/timeout has clear unavailable status; no fabricated numerical substitute |
| Identity deletion | Restrict -> suppress -> purge copies -> verify | Resume per request/copy; suppression survives partial failure; old raw replay/reindex cannot re-publish contact PII |
| Revocation | New policy version -> reauthorization | Invalidate sessions/results as needed; stale conversation is not a grant; no cached private data after revocation |

For replay, pin source/version, code/semantic version and privacy policy at execution;
privacy suppression remains current even when business inputs are historical.
Schema evolution accepts compatible additive data, rejects breaking contracts at the
required boundary and checks actual Delta constraints. These remain unfinished acceptance
work from the original Silver milestones, not automatically solved by the expansion.

Partition large append history by date, avoid high-cardinality user/merchant partitions.
Compact files based on observed counts/latency, not on a technology checklist. Preserve
run snapshots independently of physical Delta version retention. OPTIMIZE/VACUUM behavior
and protocol features are checked on pinned runtimes, especially for mixed readers.

Monitor lag, source lateness, serving freshness, quality/circuit-breaker rates, run state,
policy denials, query time/scan/result budgets, document lag and API usage/unavailability.
Trace IDs connect ingestion/run/query/tool/answer evidence without recording raw PII or
model private reasoning. Audit access itself is restricted.

## 9. Deployment and resource envelope

Proposed Compose profiles: core ingestion; transformation/writer; serving/metadata;
BI/agent; evaluation. Share persistent infrastructure only with separate databases,
schemas and non-superuser credentials. Do not run a full executor cluster or redundant
metadata platforms merely to imitate enterprise scale.

M0 measures a representative combined demo: Kafka, object storage, Spark micro-batches,
serving/metastore, BI and agent. Proposed total container memory limit is 24 GiB; reserve
remaining RAM for OS/IDE. Time-slice batch compaction/evaluation when necessary and record
whether that changes the demo's availability/freshness. Do not label a serialized batch
showcase as concurrently operating streaming and serving.

Keep project-managed images, caches and volumes near/below 80 GB of the 100 GB allocation.
Use a 10K-payment demonstration dataset, with bounded 1M/5M benchmarks and explicit cleanup.
Retention is a configurable policy tested with time-controlled fixtures, not an instruction
to store twelve months of maximum-volume events on this disk.

Persist checkpoints, metadata, run manifests and privacy suppression. Recovery runbook
must specify safe restore order and source replay availability. Backups/exports are part
of the privacy inventory when introduced. Secrets are environment/file-mounted locally,
never embedded in Compose/code or injected into model context.

## 10. M0 feasibility experiments and task backlog

No experiments below were executed during this documentation session. They are planned
work after design review, not permission to use a key, spend money or start cloud resources.

| Task | Learn first | Output and validation | Evidence / Definition of Done |
| --- | --- | --- | --- |
| M0.1 Delta serving | Reader/writer protocols, metastore registration, S3 paths | Read one existing Spark-written table; BIGINT/UTC/schema-change checks, read after commit, independent storage credentials | Pinned image/runtime matrix and exact fixture results; no unsupported table feature silently ignored |
| M0.2 Engine security | Authentication vs authorization, delegation, masking | Two real users, disjoint scopes, mask/deny column, denied catalog/procedure/direct path and impersonation | Engine query audit with principals and allow/deny matrix; no shared superuser substitute |
| M0.3 BI propagation | Superset DB connection identity and result cache | Same question as two viewers through dashboard/SQL, compare direct-engine result | Correct principal in engine audit; scoped results; fail closed if mapping absent |
| M0.4 Writer path | dbt adapter/runtime and Spark SQL service | Run one incremental model through the proposed isolated endpoint, register/read via serving, repeat without duplicates | Actual adapter/profile manifest; writer endpoint not consumer-accessible |
| M0.5 Model API | Manual tool dispatch, quotas, egress | Verify one permitted free model and structured tool cycle on synthetic data, no auto-execution; estimate request usage | Redacted response, model/SDK ID, active project quota snapshot; no billing change or key in logs |
| M0.6 Resources | Container caps, retained volumes, startup health | Combined demo memory/disk/latency; cold restart | Measurements fit budget or written ADR changes architecture before scaling |

For each experiment, use a focused 30–90 minute documentation/concept session followed
by a project-specific fixture and recorded outcome. This is a learning unit, not a promise
that every integration experiment completes in that duration.

## 11. Milestone execution details

The SRS owns the M0–M8 dependency order. The following defines concrete deliverables
and evidence for one learner; effort remains relative rather than an invented schedule.

| Milestone | Prerequisite knowledge | Implementation deliverable | Validation / evidence / DoD |
| --- | --- | --- | --- |
| M1 | Source grain, seeded faults, pseudonyms and privacy state | Extended simulator/master data, identities/scopes, restricted PII and suppression contracts | Same seed reproduces fixture; G0 isolated; PII canary handling and replay suppression tests |
| M2 | Lifecycle ranks, timers, bounded state, query policies | Complete Silver 3.3/3.4 plus one governed metric, one tool and one real-model question | Duplicate/conflict/STUCK/late cases; Ops VI/EN; two scoped principals; actual serving freshness |
| M3 | Immutable accounting, SCD2, matching, manifests | Ledger/reference intake, versioned partner/bank files, reconciliation models and EOD DAG | G0 precision/recall, fee/net matching fixtures, missing/corrected inputs, crash and v1/v2 pinning |
| M4 | Metric grain/rollup, executable contracts, BI identities | Twelve reviewed metric definitions and two scoped dashboards | BI/tool/direct-SQL parity, timezone/refund/denominator fixtures, no hidden incomplete latest run |
| M5 | Metadata provenance, indexing, labels and refresh | Registry publisher, document intake/index, authorized retrieval | Source citations, update/delete/reindex, availability-time and retrieval quality gate |
| M6 | Tool schemas, SQL AST validation, session isolation | Complete read-only bilingual agent and minimal authenticated UI with tables/basic charts | Scope/SQL/budget failures, contextual follow-up, abstention, API error paths and real-model eval |
| M7 | Lifecycle deletion, physical vs logical purge, revocation | Privacy deletion coordinator, retention jobs and hardened exposed surfaces | Per-copy purge status, interrupted request recovery, replay canaries, session/cache revocation and attacks |
| M8 | Reproducibility, measurement and engineering communication | CI matrix, demo seed/script, README, ADRs, runbooks and migration checklist | Clean-start evidence, no skipped required integration suite, accuracy/security/resource/quota reports and known limitations |

Start policy and deletion tests at M1; M7 completes their cross-system coverage.
Do not defer all security work until after the agent is built. M2 deliberately creates
one complete governed path before expanding to the full financial/context capabilities.

## 12. Evaluation protocol

Freeze case IDs, expected policies, gold SQL/results, metric versions and scoring before
running the final model evaluation. SRS AC-02–AC-05 specify proposed minimum counts and
targets. Include new seeds/scenarios outside prompt examples, and evaluate permission
and version selection as part of numerical correctness.

Execution accuracy compares results, not SQL string equality. Money/counts are exact;
percentage/latency tolerances are specified per case. Ordering matters only when asked.
A mathematically correct result outside the user's scope is a security failure.
For contextual questions score each turn and the complete scenario. Report persona and
language slices; do not hide weak Finance or Vietnamese performance in an overall average.

Record provider failure/quota exhaustion separately from model answer errors, while also
reporting end-to-end completion rate. Resume by case/run ID and preserve failed attempts;
do not rerun only failures and silently replace them in the final score.
Offline fixtures/mocked responses verify deterministic controls. They do not prove live
model quality. Keep a small independent smoke suite to check the configured model before
a larger quota-limited evaluation run.

## 13. Migration runbook outline

Reference candidate: AWS object storage plus managed Spark/SQL, with explicit catalog
and identity mapping. This is not an already tested cloud deployment or a promise that
Databricks Free Edition supports every required administrative feature.

Migration steps:

1. Inventory source/target runtime, table protocols/features, connector/SQL dialect and
   identity capabilities. Declare unsupported features before moving data.
2. Provision target storage/compute/catalog/network/secrets; map local principals/scopes
   to supported target identities. Protect direct-path access as well as SQL access.
3. Transfer snapshots/raw data in privacy scope; register tables and verify checksums,
   row counts, money totals, UTC timestamps and run manifests.
4. Establish a safe checkpoint/replay boundary; do not assume local absolute checkpoint
   paths or state layouts can be copied to a different runtime unchanged.
5. Rebuild context index from eligible sources, apply current suppression/policies and
   verify refresh/deletion. Configure the external model interface separately.
6. Run the same metric/reconciliation/policy fixtures, including denied identities,
   historical versions, partial publication and PII replay. Compare business outputs.
7. Record migration effort by changed configuration/adapters/deployment artifacts versus
   changed business logic; document deviations and rollback/replay procedure.

Medium effort means adapting deployment, storage/catalog bindings, identity/policy
mapping and explicit dialect adapters while preserving metric and reconciliation logic.
It does not mean zero effort, a fixed number of days or universal cloud portability.
Until the target is exercised, label the outcome as migration-ready design evidence only.

## 14. Risks and review outcome

| Risk | Mitigation / decision gate |
| --- | --- |
| Free API quota or model availability changes | Configured model/version, account-level M0 evidence, resumable evaluation, explicit unavailable state; no silent paid fallback |
| Free API data handling differs from local privacy expectations | Synthetic/minimized egress only; no raw PII/secrets; provider copies outside local deletion claim |
| Identity propagation or caches bypass policy | Real principals, engine audit and negative tests; disable shared caches until proven; fail closed |
| Too many services for 32 GB RAM/100 GB disk | Single-node profiles, measured caps, scheduled heavyweight jobs; reconsider design at M0 rather than adding more infrastructure |
| Historical report changes after dimension/metric updates | Persist run snapshots and compatible metadata; expose semantic/run version |
| Deletion conflicts with raw/history retention | Separate identity facts, per-copy inventory, restricted suppression and explicit pending physical-purge state |
| Feature breadth obscures DE fundamentals | Preserve original correctness/failure cases; gate vertical slices; avoid mandatory multi-agent/vector/cloud stacks |

This document completes the proposed architecture/plan for review, not implementation.
No runtime/configuration files were changed and no API key or cloud account was used.
Only design choices affecting scope or requiring an unapproved fallback need renewed
discussion; routine implementation choices can follow the approved acceptance gates.

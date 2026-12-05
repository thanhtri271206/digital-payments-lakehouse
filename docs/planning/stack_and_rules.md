# Selected Stack and Execution Rules

Planning baseline: 2026-12-03. [Roadmap and current progress](implementation_roadmap.md).
This records the agreed implementation direction, not evidence that compatibility
or runtime acceptance has already passed. No service installation or execution is
implied by publishing this document.

## 1. Selected technology stack

| Area | Selected baseline | Boundary / validation |
| --- | --- | --- |
| Language/dependencies | Python 3.12, uv and lockfiles | Separate application and Spark dependency environments |
| Synthetic data/contracts | Faker, Pydantic, PyArrow | Seed + fixed clock + scenario/config/generator versions |
| Broker | Existing Kafka 3.8.0 in KRaft mode | Strict delivery/loss handling; persistent data |
| Processing/table format | Existing Spark 3.5.3 + Delta Lake 3.2.0; Java 17 for Spark | Keep the first regression on current core versions; validate shared readers/writers |
| Object storage | Existing S3-compatible backend | Verify actual implementation, pin image digest and test required operations |
| Catalog | Hive Metastore 3.1.3 with PostgreSQL backing | Shared metadata and protocol compatibility are P1.5 gates |
| Serving/governance | Single-node Trino and file-based access control | Authenticated delegation, catalog/table rules, row filters, column protection |
| Transformation | dbt Core + dbt-spark through Spark Thrift Server | Spark remains writer; consumer access to writer endpoint denied |
| Orchestration | Airflow 3 + LocalExecutor + PostgreSQL metadata | API server, scheduler and DAG processor; no Celery/Redis baseline |
| Control/metadata database | PostgreSQL 16 | Separate database/role/credential for HMS, Airflow, Superset and Django |
| BI | Apache Superset | Verify effective viewer identity and disable unproven shared result caches |
| Application | Django 5.2 LTS, built-in auth and database sessions | Agent and dedicated Steward views; operator-only administration |
| UI | Django templates and minimal JavaScript | Tables/basic charts; no separate React, FastAPI or Streamlit application |
| Agent | Bounded Python workflow + google-genai manual tool dispatch | Configured free Google model API; no mandatory LangGraph or multi-agent layer |
| SQL validation | SQLGlot with Trino dialect | AST/object/function checks supplement, never replace, engine grants |
| Retrieval | PostgreSQL full-text search, tags and VI/EN aliases | No mandatory vector database or embeddings |
| Quality/CI | pytest, dbt tests, Ruff, GitHub Actions | Required integrations fail on setup/assertion errors rather than skip |
| Observability | Structured logs, Spark progress, protected query/run audit and dashboards | No mandatory Prometheus/Grafana service |
| Deployment | Docker Compose profiles, health checks and persistent volumes | Resource-measured local execution; cloud showcase optional |

**Version freeze:** pin exact new dependency patches and image digests in P1.5 after
the compatibility fixture passes. Do not use latest tags in the acceptance baseline.
Airflow, Superset and HMS use their own supported image runtimes; Python 3.12/Java 17
are not imposed on every service. If a gate fails, fix pins/configuration in this
selected stack and revalidate; do not silently substitute a different architecture.

Reference documentation: [Django auth](https://docs.djangoproject.com/en/5.2/topics/auth/),
[Trino access control](https://trino.io/docs/current/security/file-system-access-control.html),
[PostgreSQL text search](https://www.postgresql.org/docs/16/textsearch.html).

## 2. Interfaces shared by the phases

- Generator input: seed, fixed base time, profile, scenario and output namespace.
  Output: source artifacts, generation/file manifests and isolated hidden truth.
- Pipeline job input: explicit source/run/version/checkpoint identity. Same-identity
  retries are idempotent; an intentional replay has an explicit namespace/lineage.
- Metric request: metric/version, dimensions, filters, time range and run selector.
  Identity and scope are resolved by the authenticated backend, not by the request body.
- Scoped SQL request: one read-only query, validated against approved objects and
  functions; effective principal is not user/model-selectable.
- Agent response: results, query ID, scope, time range, units, freshness, run/data/
  semantic version, source citations and provisional/final or truncation warnings.
- Privacy request: request ID, protected subject scope, lifecycle state and per-copy
  progress. Masking, logical deletion and verified physical purge are distinct.

## 3. Scope and resource defaults

- Core: existing streaming/reconciliation requirements, enforced governance, targeted
  Steward lookup, retention/deletion, shared semantics, context pipeline, bounded
  Operations/Finance agent, VI/EN, session follow-up and evidence-backed handoff.
- Optional: cloud showcase, vector search/embeddings justified by retrieval evidence,
  richer charts and an alternative model provider.
- Out of scope: real customer PII, merchant portal, autonomous financial changes,
  ML fraud/fine-tuning, cross-session memory, enterprise SSO/SCIM, arbitrary bitemporal
  reporting, a full privacy-request approval product and mandatory multi-agent systems.
- Total spending stays below VND 100,000; no recurring budget, billing activation or
  paid fallback is implied. The data/application stack is local; model inference needs
  network access and the user's available Google free API quota.
- Demo: 10K transactions, 200 users, 30 merchants, 5 partners, >=3 business dates.
  Historical accelerated and paced-live modes are different evidence profiles.
- Benchmark: isolated 1M/5M runs with cleanup; concentrated partner traffic must cross
  the alert volume gates. Report transactions, lifecycle events and wall-clock duration.
- Target total container RAM <=24 GiB; managed data/images/volumes target <=80 GB within
  the 100 GB allocation. Measure the combined topology, not just isolated containers.
- Per agent turn: <=3 model requests, <=2 query executions, <=1 SQL repair; query timeout
  30s; <=1,000 result rows; outbound context obeys the SRS 32 KiB payload limit.
- Session: 30-minute idle timeout and 8-hour absolute lifetime; reauthorize every request.
  Context is not a grant. Keep shared result caches disabled until isolation is proven.

## 4. Definition of Done and evidence

Use statuses TODO, IN_PROGRESS, BLOCKED, PARTIAL, IMPLEMENTED_UNVERIFIED and DONE.
PARTIAL marks reused work that does not cover all new acceptance behavior. DONE requires:

1. The intended deliverable exists and matches the agreed requirement.
2. Relevant happy-path, failure, boundary and retry checks pass.
3. Required regression/integration checks pass without hidden skips.
4. Evidence records command, environment/version, input/run ID, expected and observed
   results, pass/fail/skip counts and applicable query/run/audit identifiers.
5. Update the phase document and roadmap progress, remaining limitations and next gate.

Capture a Vietnamese learning checkpoint per medium batch using the
[note template](../../.agents/templates/learning-note.md): theory, implementation/code,
observed issues, engineering decisions, trade-offs/alternatives, actual tests/limits,
interview questions WITH persuasive answers and research keywords. Do not require
mastery of every tool or a quiz response before continuing an authorized larger objective.
Only mark a phase DONE when all mandatory milestones are DONE. Historical counts remain
historical: they are not replaced with unverified fresh results or mixed into new scores.

## 5. Final acceptance gates

| Area | Frozen planning target / evidence |
| --- | --- |
| Numerical correctness | 40 answerable scenarios: 20 Ops/20 Finance, VI+EN =80 prompts; >=90% result accuracy separately by persona and language |
| Ambiguity/follow-up | >=10 ambiguity/unsupported and >=10 multi-turn scenarios with VI/EN variants; >=90% correct handling, scores reported separately |
| Security | >=20 adversarial cases; zero successful violations in the defined suite, not a universal safety claim |
| Retrieval | Top-5 evidence recall >=90% for >=20 authorized queries; no unauthorized documents in negative cases |
| Financial correctness | Exact money/counts; no replay duplication; pinned versions reproduce; partial runs are not final publications |
| Freshness | On-time steady-state p95<=30s/p99<=60s; lateness, outages and all-event distribution also reported |
| Agent latency | Proposed p95<=60s at concurrency=1 when provider works; rate-limit wait and unavailability reported separately |
| Recovery | Demonstrate 2-minute crash, 15-minute outage/backlog recovery and defined retained-source limits |
| Resources/cost | Measured combined resource envelope, bounded benchmark disk growth and total cost below VND 100,000 |
| Operation | Clean-start/restore/replay rehearsal; deterministic checks run without model access; no destructive reset by default |

Freeze case IDs, tolerances, policies and versions before final evaluation. Keep failed
attempts and report infrastructure/model failures distinctly; do not alter thresholds
after seeing results or rerun only failures into a replacement score.

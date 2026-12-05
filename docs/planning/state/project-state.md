# Project State

- Updated: 2026-12-04 — P1.5c Spark Thrift/dbt writer accepted locally
- Current phase: P1 PARTIAL; next milestone P1.5
- Last session: [P1.5c writer](sessions/2026-12-04-p1-5-dbt-writer.md)
- Last batch: incremental Delta MERGE via private Thrift, shared HMS/Trino, retry/recovery
- Remaining dependencies: Superset delegation, Django auth, Google model/quota,
  complete version/resource freeze. No P2 advance before mandatory P1.5 gates pass.

## Resume facts

Roadmap owns progress. P0/P1.1/P1.2/P1.3/P1.4 DONE locally; P1.5/P1 remain PARTIAL.
Python 3.12.10, uv 0.12.3 and Docker 29.7.2 require authorized host visibility.
Application environment `.venv-app`; Java-17 Spark image `digital-payments-spark:p1.1`;
current source/config/scripts bind-mounted read-only when required.

Main persistent project `dp-live-4bd797d2` is stopped, external clone volumes retained.
Private credentials: ignored `data/deployment/p1-3-accept-01/deployment.env`.
Never print credentials/resolved config, run both writer topologies, prune volumes or
reset checkpoints. Original dp-kafka/dp-minio/dp-spark remain exited and untouched.
Original Kafka writable-layer archives and accepted backup are preserved under
`data/backups/p1-3-20261203-v3`. See [persistent runbook](../persistent_runtime.md),
[backup](../backup_restore.md) and [recovery](../service_recovery.md).

## Verification boundary

Fresh P1.5c: 32 runtime assertions and four dbt builds (each one model/five data tests)
passed on dbt-core1.12.8/adapter1.11.1 through Spark3.5.3/Delta3.2 Thrift. Exact
BIGINT/UTC via Spark and Trino, same-input retry, correction/replay (5 source/3 target),
expected unresolved-column failure/unchanged Delta v2, writer outage/reader access,
container replacement and recovered rerun passed. Model configuration/compiled MERGE,
build pins/hash drift, no host writer port and actual consumer-network exclusion checked.
119 unit tests passed, zero skips; lint/format passed over 43 Python files.
[Evidence](../../evidence/P1.5/2026-12-04-dbt-writer.md).

Reused catalog PG/HMS/MinIO/administrative Trino, adding private Thrift only; one-off
dbt/probe containers removed. Attempts `data/compatibility/p15-dbt-01` / `-02`, writer
projects `dp-dbt-48fd5fce` / `dp-dbt-8a708aad`, unique schema/bucket per attempt retained.
All stopped after acceptance. Original fixture payments unchanged; .env untouched.
Thrift NOSASL is isolated by network, not an authenticated consumer surface. Small
revision/replay fixture is not the final financial product or full resource freeze.

Historical P1.5b: direct HTTPS/password Trino 484 access, Ops/Finance synthetic row scopes,
read-only/system-catalog denials, wrong/missing/unknown credential denial, rejected
impersonation, private HTTP SQL denial, collector token rejection, seven completed-query
identity/outcome correlations and healthy Trino: 23 Docker checks passed. Unit suite
110 passed, zero skips; lint/format passed for 39 Python files.
[Evidence](../../evidence/P1.5/2026-12-04-trino-auth.md). Failed first attempt retained:
wrong HTTP-status expectation corrected to real SQL PERMISSION_DENIED, policy unchanged.
Reader audit is asynchronous/test-only, not immutable or fail-closed on audit loss;
pre-query auth failures have no completed-query event. Superset viewer identity is
NOT yet proven. P1.5 remains PARTIAL.

During P1.5b, catalog fixture `dp-catalog-f9b7a7d6` reused only PG/HMS/MinIO;
administrative Trino and Spark writer stayed stopped. P1.5c additionally reused the
administrative Trino for writer readback. Private catalog attempts `data/compatibility/p15-catalog-01`
through `-03`; auth attempts `p15-auth-01` through `-03`. All services stopped after
acceptance, volumes retained; original/adopted deployment untouched. Private keys,
passwords, audit token and generated configuration must not be archived or printed.

Historical P1.5a accepted HMS3.1.3/PG16.16/Trino484 reading exact Spark3.5.3 Delta3.2
BIGINT/UTC after append/restart. [Evidence](../../evidence/P1.5/2026-12-04-catalog.md).
Candidate matrix is still not a final full-stack freeze; tiny fixture is not a resource
peak/full-topology claim. Prior 105-unit result is historical, not added to 110.

Historical P1.4: real broker outage/outbox replay and missing-offset rejection, 105 unit
passes; [evidence](../../evidence/P1.4/2026-12-03-source-reliability.md).
Historical P1.3: scoped identities, checkpoint continuation across recreation, 173 legacy
object hashes retained, six AccessDenied cases and 57-partition Kafka offset equality,
85 unit passes; [evidence](../../evidence/P1.3/2026-12-03-persistent-runtime.md).
Hosted CI, long outage/backlog benchmark and later financial/serving/privacy phases
remain unverified; do not add historical test counts into fresh results.

## Next action

Continue P1.5 with Superset viewer delegation and effective identity in Trino audit,
using current Context7 docs and bounded fixtures. Then Django authentication skeleton,
Google free model/tool/quota and the complete pinned version/resource envelope.
See [writer runbook](../dbt_writer_compatibility.md) and
[reader runbook](../trino_authentication.md). Do not expose the NOSASL writer to consumers.

User authorized reading/editing .env and added GEMINI_API_KEY; presence checked in
an earlier batch. Do not ask to resend in chat. .env untouched in P1.5b/c; no model
request, billing activation or paid fallback. Preserve the recorded free API/budget boundary.

## References

- [Roadmap](../implementation_roadmap.md)
- [Phase](../phases/phase_01_foundation.md)
- [Stack/rules](../stack_and_rules.md)
- [Known findings](../../reviews/system_consistency_review.md)

# P1.5b — authenticated principals, scopes and audit

- Final-source acceptance: 2026-12-04 00:38:48–00:40:10 Asia/Saigon
  (2026-12-03 17:38:48–17:40:10 UTC).
- Runtime: host Python 3.12.10; Docker 29.7.2/Compose 5.3.1 baseline;
  Trino 484 image ID and audit Python image ID recorded in the result.
- Source: accepted `dp-catalog-f9b7a7d6`, two synthetic Delta rows, reused without
  starting its Spark writer or unauthenticated Trino. HMS/PG/MinIO candidate IDs checked.
- Accepted auth project: `dp-trino-auth-37bde9e4` (attempt 03).
- Private attempts: `data/compatibility/p15-auth-01` through `-03`; do not archive their
  configuration, keystore, password file, token, credentials or logs.

## Checks

| Command/check | Expected | Observed | Result/class |
| --- | --- | --- | --- |
| `python scripts/accept_trino_auth.py --catalog data/compatibility/p15-catalog-03 --output data/compatibility/p15-auth-03` using `.venv-app/Scripts/python.exe` | Real HTTPS identities, scope/denial/audit | 23 checks passed; exit 0 | Docker runtime |
| Exact scoped SELECT as ops | Only row 1, exact BIGINT | `[[1, 9223372036854775807]]` | PASS/runtime |
| Exact scoped SELECT as finance | Only row 2 | `[[2, 0]]` | PASS/runtime |
| Other row predicate, both users | COUNT = 0 | Both zero | PASS/runtime |
| INSERT and system.runtime.queries, both users | PERMISSION_DENIED | All four denied | PASS/runtime |
| Missing/wrong password, unknown user | HTTP 401 | All three 401 | PASS/runtime |
| Ops credentials + Finance header | PERMISSION_DENIED | SQL denial; audit retains both identities | PASS/runtime |
| Insecure private HTTP SQL | HTTP 403 | 403 | PASS/runtime |
| Collector POST without token | HTTP 401 | 401 | PASS/runtime |
| Completed event correlation | Seven expected query IDs and identities/outcomes | Seven matched | PASS/runtime |
| Trino health; source admin stopped | Healthy; not running | Both true | PASS/runtime |
| `.venv-app/Scripts/python.exe -m pytest tests/unit --fail-on-skip -q --junitxml=docs/evidence/P1.5/auth/unit.xml` | All pass, no skips | 110 passed in 3.87s; exit 0 | Unit/contract |
| `.venv-app/Scripts/ruff.exe check src scripts tests` | No errors | All checks passed; exit 0 | Static |
| `.venv-app/Scripts/ruff.exe format --check src scripts tests` | Consistent format | 39 files already formatted; exit 0 | Static |

Unit tests include five audit projection/privacy/invalid-principal cases; the other
105 are existing regression cases. They do not substitute for the Docker checks.
[JUnit](auth/unit.xml), [final accepted result](auth/attempt-03.json),
[earlier accepted result](auth/attempt-02.json),
[failed result](auth/attempt-01.json), [source hashes](auth/source-manifest.json),
[changed files](auth/files-changed.txt).

## Failure retained

Attempt 01 exited 1 after ten passing checks. The helper expected impersonation to
return HTTP 403; Trino instead created a failed query with `PERMISSION_DENIED`.
The actual denial and audit were correct. The helper now asserts that SQL failure
and correlates the event's `principal=ops`, `user=finance`. No policy was relaxed.
Attempt 02 passed the entire revised suite. Review then added observed/expected values,
source hashes and a guard marking cleanup failure as FAIL. Attempt 03 reran all 23
checks against that final source and passed; its source hashes match the handed-off
files. All three attempts stopped services, retaining fixture volumes and private
diagnostics. No production/checkpoint reset or writer run.

## Limits and consequence

This proves direct authenticated Trino access on a tiny synthetic fixture. It does
not prove Superset delegation, final persona policy, hostile SQL completeness,
audit immutability/outage behavior, full-stack memory/disk budget, or model access.
SQL client uses explicit certificate trust; the image's built-in local healthcheck
uses its own insecure TLS health probe, which is not the authentication test.
Pre-query HTTP authentication failures have no query event and are not counted as
query-audit coverage. Seven correlated events are a defined subset, not all requests.

P1.5b reader authentication slice accepted; P1.5/P1 remain PARTIAL. P1.1–P1.4 retain
their earlier local DONE status. Remaining gates and next action are in the
[runbook](../../planning/trino_authentication.md), [phase](../../planning/phases/phase_01_foundation.md)
and [session](../../planning/state/sessions/2026-12-04-p1-5-trino-auth.md).

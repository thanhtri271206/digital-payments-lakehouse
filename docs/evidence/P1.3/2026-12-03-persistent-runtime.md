# P1.3 — Persistent runtime and scoped credentials acceptance

- Final source/state check: 2026-12-03 23:09:35 +07:00.
- Scope: finish P1.3 after accepted backup, restored-service rehearsal and shared
  config batches. P1.3 DONE locally; phase P1 remains PARTIAL, next P1.4.
- Environment: existing host Python 3.12.10, Docker 29.7.2 / Compose v5.3.1;
  Kafka 3.8.0, existing silo and Java-17 Spark/Delta images, current source mounted
  read-only. No dependency upgrade, model/API/billing or cloud deployment.
- Main project: `dp-live-4bd797d2`; named volumes adopted from the PASS recovery
  `p1-3-recreate-02`. Original dp-kafka/dp-minio/dp-spark and their source volumes
  remain unchanged/exited. Legacy main Compose preserved byte-for-byte at the
  time of replacement as `docker/compose.legacy.yml`.

## Commands and checks

| Actual command/check | Observed | Exit / class |
| --- | --- | --- |
| `python scripts/accept_persistent_runtime.py --recovery data/recovery/p1-3-recreate-02 --output data/deployment/p1-3-accept-01` | Main persistent project, init twice, actual simulator/Spark identities, permissions and three-service recreation accepted; project stopped | 0; real Docker/MinIO/Kafka/Spark |
| `python -m pytest tests/unit --fail-on-skip -q -p no:cacheprovider --junitxml=.tmp/p1-3-deployment-unit.xml` | 85 passed in 1.82s, zero fail/error/skip; includes four new deployment-contract cases | 0; unit/contract |
| Focused main-project Kafka recreation, `kafka-get-offsets.sh --bootstrap-server kafka:29092 --time latest` before/after | Kafka container ID changed; exact sorted offset inventory equal, 57 partitions, sum of latest offsets 253; stopped afterward | 0; real broker |
| Ruff check and format over `src tests scripts`; `git diff --check` | Passed after initial import/format correction; 30 executable files formatted | 0; static |
| Original `docker inspect` / final `docker ps` | Sources exited; no deployment/test container left running | 0; lifecycle verification |
| Missing DP_* main config / resolved default network checks | Missing configuration rejected with exit 1; valid default main has no published host ports and an internal data network | Validator 0; secrets processed only in memory |
| Final document/evidence checks and bootstrap shell syntax | 111 relative links across 10 documents valid; archived result JSONs hash-identical; JUnit 85/0/0/0 verified; `sh -n` bootstrap passed | 0 |

The focused Kafka test started only this accepted project's Kafka, captured ID and
offsets, force-recreated it with healthcheck wait, asserted both ID replacement and
exact offset equality, then stopped it in finally. Partition count includes internal
`__consumer_offsets` and prior probe topics; it is not 57 payment partitions.
The reproducible full acceptance helper now also checks Kafka offset equality
around its own three-service recreate. That guard was added after the first full
run and independently exercised by the focused check; no extra full-run claim.

## Accepted behavior and actual artifacts

- [Full actual result](persistent/result.json): bootstrap rerun successful,
  simulator publishes a new Parquet G0 with exactly 2 rows, 6 actual AccessDenied
  scope checks, 3 service container IDs replaced, stream/checkpoint results below.
- [Kafka actual result](persistent/kafka-result.json).
- [Actual JUnit](persistent/unit.xml). Do not add historical suite counts to 85.
- 173 pre-adoption current S3 objects matched content hashes after adoption;
  the full current-object snapshot matched across main-service recreation.
- Scoped Spark wrote/read a Delta source/sink and S3A checkpoint: IDs 0–2 before
  replacement; append IDs 3–4 afterward; repeated same-checkpoint runs produced
  exactly IDs 0–4. This is actual checkpoint continuation, not a mock/hash-only test.
- Simulator cannot put/read Bronze; Spark cannot put G0; neither can read a real
  private control object. A simulator Bronze write remained denied after recreate.
  Only explicit `AccessDenied` counts: unrelated network/auth/not-found errors fail.
- Service accounts remain usable after replacement. Root env is only injected
  into server/bootstrap roles; Spark runtime env inspected without printing values,
  and both workers' isolation is covered by configuration-contract tests.
- Default deployment has no published host ports and an internal data network.
  Acceptance used an explicit admin overlay exposing only random loopback S3;
  Kafka, Spark and console remained unpublished.

## Safety, corrections and limits

The adoption helper refuses a failed recovery result or a volume with a running
writer. Secrets are newly generated and stored only in ignored
`data/deployment/p1-3-accept-01/deployment.env`; no root/worker secret was printed.
Containers and external named volumes are retained stopped, not deleted/pruned.
Source backups and original container writable layers were never replaced.

MinIO user/policy bootstrap repeated successfully on the actual local implementation.
Context7 notes policy creation behavior depends on server handling; this repeat
test is evidence for the installed image, not a universal upsert guarantee.
Initial import-order/formatter findings were fixed and final checks passed.

This gate proves the defined local persistence/config/credential foundation.
It does not prove all IAM adversarial cases, historical S3 versions, all business
pipeline replay behaviors, cloud recovery, source delivery reliability or full
BI/AI governance. Kafka remains plaintext on the internal network. Exact images/
patches, large-file/multipart and new-reader compatibility remain P1.5+ gates.
The simulator currently can swallow G0 publication errors: harness verified the
actual Parquet object, rather than accepting a zero exit alone. Fix remains P1.4.

Context7 used `/minio/mc` and `/docker/compose`; documented flags were exercised on
the installed binaries. No hosted workflow was dispatched or branch protection changed.

[Runbook](../../planning/persistent_runtime.md) ·
[Learning](../../learning/P1.3/2026-12-03-persistent-runtime.md) ·
[Handoff](../../planning/state/sessions/2026-12-03-p1-3-complete.md).

[Exact batch file inventory](persistent/files-changed.txt).

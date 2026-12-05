# P1.4 — Source reliability acceptance

- Checked: 2026-12-03, runtime reconciliation at 23:29:50 +07:00.
- User scope: continue mentor execution; permission to operate `.env` also granted.
  This batch did not require reading/modifying `.env`; no secrets were printed.
- Host: existing Python 3.12.10 / locked `.venv-app`; Docker 29.7.2; disposable
  Kafka 3.8.0, existing Java-17 Spark/Delta image with current source mounted readonly.
- Targets: unique test broker/network, fresh `p14-source-probe` topic, local
  `.tmp/p1-4-live-01` Delta sink/checkpoint/outbox. No deployment volume mounted.
  Original dp-kafka/dp-minio/dp-spark remained exited; adopted deployment unchanged.

## Actual checks

| Command/check | Observed | Exit / class |
| --- | --- | --- |
| `python -m pytest tests/unit --fail-on-skip -q -p no:cacheprovider --junitxml=.tmp/p1-4-unit.xml` | 105 pass, 0 fail/error/skip in 1.33s | 0; [actual JUnit](unit.xml) |
| `python scripts/accept_source_reliability.py --output .tmp/p1-4-live-01` | Real stopped-broker failure, restarted-broker replay and missing-offset failure accepted | 0; [actual summary](result.json) |
| Simulator CLI against temporary MinIO with deliberately invalid synthetic credentials | Nonzero exit, `Required Ground Truth publication failed`, test secret absent from output | Validator 0; [actual result](p1-4-export-result.json) |
| Actual simulator CLI dry-run with new `--event-outbox`, then same path again | First command created artifact; second exited nonzero and retained original | Validator 0; actual CLI behavior |
| Ruff check/format over executable source | Passed after import/format correction; 34 files formatted | 0 |
| `docker inspect` originals / final `docker ps` | Original sources exited; temporary test containers removed | 0 |
| Final documentation/evidence checks | 117 relative links across 10 documents valid; archived live JSON hashes match; JUnit 105/0/0/0 independently parsed; final lint/diff passed | 0 |

The early unit run had 99 passes. Final 105 includes constructor-redaction and
five invalid-timeout cases; counts are not added together. No full historical
Bronze/Silver suite was relabelled as freshly run. Changed Kafka-reader behavior
was exercised in a real Kafka/Spark/Delta stream below.

## Failure injection and recovery

- Unit checks inject callback failure, missing callback, nonzero flush remainder,
  flush exception, persistent/transient queue-full and enqueue failure after a
  prefix. Every incomplete case raises; transient BufferError retries preserve the
  same envelope. Entire input serializes before any enqueue.
- Producer constructor and invalid timeout errors fail before publication; client
  exception text does not reach DeliveryError. Native librdkafka may still emit
  connection diagnostics; no SASL/secret config is used in this probe.
- Mocked G0 upload failure and real local export failure block Kafka; requested
  G0 failure does not create a replay-ready outbox. Actual MinIO rejection also
  causes a nonzero simulator CLI instead of the former swallowed failure.
- [Outage](outage.json): broker was actually stopped, three events enqueued,
  delivered count zero and visible DeliveryError. This cannot pass because of an
  unrelated constructor/config failure: expected enqueue/delivery counts checked.
- [Recovery](recovery.json): same durable outbox replayed after broker restart,
  three records consumed and exact event IDs matched. No fresh simulator clock or
  regenerated payload was used.
- [Loss](loss.json): Spark consumed three initial records into Delta using the
  production `read_kafka_stream` factory and checkpoint. Then probe offsets 3–5
  were produced but deleted before checkpoint resume, followed by offset 6.
  Resume from offset 3 raised an actual data-loss exception; unexpected error
  causes or a successful/silent skip would fail the acceptance helper.

## Scope and limits

P1.4 DONE locally: strict loss handling, delivery accounting, mandatory G0 failure,
bounded queue/client retry and explicit retained-envelope replay behavior accepted.
Phase P1 remains PARTIAL; P1.5 is next.

No unlimited recovery/exactly-once claim: acknowledgements can be ambiguous after
timeout; replay with a fresh producer may duplicate an acknowledged prefix. Event
IDs and explicit checkpoint/run namespace must support downstream reconciliation.
No retained source/Bronze/outbox means genuinely lost records cannot be recovered.
The probe covers a brief actual outage, not the final 15-minute backlog/SLO benchmark.
Outbox is a local durable artifact, not a transactional Kafka/G0 outbox service.

Context7: Confluent `/confluentinc/confluent-kafka-python` (callback/flush/BufferError
and delete_records); Spark `/apache/spark` requested 3.5.3, closest indexed 3.5.7
served. Actual runtime remained Spark 3.5.3 / Kafka 3.8.0. No dependency upgrade,
model/cloud API or billing action. All test deletion was confined to the fresh
probe broker; source/deployment records, checkpoints and `.env` unchanged.

[Runbook](../../planning/source_reliability.md) ·
[Learning](../../learning/P1.4/2026-12-03-source-reliability.md) ·
[Session](../../planning/state/sessions/2026-12-03-p1-4-source.md).

[Batch file inventory](files-changed.txt).

# Checkpoint 3.2 — Deduplication, late routing and correction

> Historical checkpoint record. Current scope and execution order are governed by
> [SRS v4.1](../../requirements/srs.md) and the [architecture plan](../../architecture/platform_design.md).
> Earlier continuation instructions and test counts below describe that checkpoint;
> they do not authorize resuming implementation or establish fresh verification.

## Scope and prerequisites

CONFIRMED: checkpoint 3.1 validated staging is available in MinIO and Docker
`dp-spark` is running. The learner authorizes continuing with implementation.
Minimum knowledge: event time vs ingestion/processing time, key/grain, Delta
MERGE, micro-batch checkpoints. Learn durable state and recovery while building.

## Decision: explicit durable watermark

Compare two alternatives:

1. Spark `withWatermark(...).dropDuplicatesWithinWatermark(["event_id"])` provides
   bounded native state. Late inputs may be dropped, without an automatic DLQ
   side output. Adding a separate audit query requires coordinating its decisions.
2. A Delta batch journal freezes the watermark used for each micro-batch; explicit
   routing preserves late records, and insert-only history MERGE enforces event-ID
   uniqueness across batches and replays. This scans durable history and is not
   bounded native Spark dedup state.

DECISION: option 2 for this checkpoint, prioritizing auditable no-loss routing.
This satisfies the dedup/late/correction mechanism but does not claim completion
of a native state-store benchmark. Revisit during scale testing/Gold aggregation.

## Routing contract

- Source lateness: `ingestion_time - event_time`; >120 seconds goes to DLQ even
  in the first batch, matching simulator G0 semantics.
- Watermark before batch: previous completed batch's maximum eligible event time
  minus 120 seconds; it never moves backward. No wall-clock advancement on idle
  source or during an outage.
- Also route `event_time < watermark_before` to DLQ. Equality is accepted: the
  project's strict >120s boundary is explicit, not advertised as Spark's native
  operator boundary. All records in one batch use the same frozen watermark.
- Late reason distinguishes source lateness from a record behind the watermark.
- Future timestamps/clock quality remain a risk: this checkpoint does not add a
  clock-skew policy to the approved contract.

## Implementation tasks and acceptance

| Task | Outcome | Validation and evidence / DoD |
| --- | --- | --- |
| 3.2.1 Durable routing state | PREPARED/COMPLETED batch journal, fixed watermark and policy on retry | Inject a failure after the first sink; rerun and compare routing. Reject policy changes and a new batch while one is incomplete. |
| 3.2.2 Unique event history | Dedup source batch deterministically before insert-only MERGE; history partitioned by UTC event_date | Duplicates within/across batches, repeated replay, conflicting immutable payload under one event ID fails visibly. |
| 3.2.3 Late DLQ | Preserve typed event/raw payload/lineage, late reason and frozen watermark; unique by Kafka delivery coordinates | Source >120s, exactly120s, watermark equality/older, idle source and backlog. |
| 3.2.4 Batch correction | Idempotently insert missing late events into history, then mark DLQ rows corrected | Failure between history and DLQ marking; rerun adds no duplicate history. Current lifecycle and Gold correction remain later work. |
| 3.2.5 Verify and teach | Docker tests, deterministic G0 routing comparison, actual MinIO smoke run/restart | Record observed counts; explain theory, failure modes, syntax and search keywords; pause for learner. |

Only one writer at a time per target root, including correction. Journal identity
must remain paired with its checkpoint; resetting a checkpoint is an explicit
replay workflow, not a normal restart. No multi-table ACID is claimed.

Core scope above; Stretch: native state-store comparison and performance tuning.
Out of scope: transaction current state, STUCK, Gold, Airflow scheduling, schema
evolution batch breaker and full physical contract enforcement (still open).

## Execution result and learning gate

- [x] Journal freezes policy/watermark; partial failures and policy drift tested.
- [x] History MERGE deduplicates within/across batches and detects payload conflicts.
- [x] Late deliveries retain lineage and explicit reason; exact boundaries tested.
- [x] Idempotent batch correction survives a failure before DLQ acknowledgement.
- [x] Deterministic G0 comparison and actual Structured Streaming restart tested.
- [x] Docker: 7 new routing tests pass; updated policy test + 55 regression tests pass.
- [x] Actual MinIO: 250 unique history events, version 0 after restart; journal COMPLETED.
- [x] Theory/engineering/search-keyword learning note written; pause before 3.3.

Observed tuning issue: the first MinIO run used 200 shuffle partitions for 250 rows
and logged Parquet writer memory warnings. Config now defaults to 4 for new queries
and correction; the existing streaming checkpoint restores 200 on restart. Preserve
that checkpoint; tuning an existing lineage needs a separately validated migration.

Detailed evidence and limitations:
[milestone_3_2_learning_notes.md](../../learning/legacy/milestone_3_2_learning_notes.md).

## Sources consulted via Context7

- [Spark Structured Streaming guide](https://github.com/apache/spark/blob/v3.5.7/docs/structured-streaming-programming-guide.md):
  closest indexed 3.5.x guide to runtime 3.5.3.
- [Delta deduplication with MERGE](https://github.com/delta-io/delta/blob/v3.2.1/docs/source/delta-update.md):
  closest indexed 3.2.x guide to runtime 3.2.0; deduplicate source before MERGE.

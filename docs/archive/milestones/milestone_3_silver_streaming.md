# Milestone 3 — Stateful Streaming, Silver and Data Quality

> Historical checkpoint record. Current scope and execution order are governed by
> [SRS v4.1](../../requirements/srs.md) and the [architecture plan](../../architecture/platform_design.md).
> Earlier continuation instructions and test counts below describe that checkpoint;
> they do not authorize resuming implementation or establish fresh verification.

## Execution agreement

The SRS remains the requirements baseline. The current user instruction authorizes
implementation with an explanation after each substantial learning checkpoint.
Implement one checkpoint per session and pause for the learner to review it.
Technical plans are in English; learning notes are in Vietnamese.
From checkpoint 3.2 onward, include theory, engineering failure modes/trade-offs,
basic syntax and focused search keywords in the learning notes.

## Starting state

- CONFIRMED: the learner reports Milestone 2 complete; its five acceptance checks
  are marked complete. This session does not claim to have rerun those checks.
- CONFIRMED: Bronze contains raw JSON and Kafka topic/partition/offset lineage.
- CONFIRMED: configuration specifies error rate > 5% and batch size >= 50.
- DECISION: complete checkpoint 3.1 first, then pause. Do not label the whole
  Milestone 3 complete after this checkpoint.

## Checkpoint plan

| Checkpoint | Objective and implementation output | Minimum knowledge | Validation / evidence / Definition of Done |
| --- | --- | --- | --- |
| 3.1 (this session) | Bronze Delta stream → typed validation → quarantine or validated staging; 5% circuit breaker; retry-safe writes | JSON contract, Python type annotations, micro-batch, exception, checkpoint | Test poison records, exact 5% boundary, batches below 50, additive fields, UTC, BIGINT limits, retries and partial failures. Save commands and observed results. Explain architecture and syntax in a learning note. |
| 3.2 | Deduplication, event-time watermark, late DLQ and correction path | event time vs processing time, state, watermark advancement | Duplicate within/across batches; >120s late, exact boundary, idle source, outage catch-up; no silent loss. Capture G0 comparisons. |
| 3.3 | History + pre-aggregated current-state MERGE; terminal exceptions; dynamic STUCK timer | grain, state ranks, Delta MERGE, timer | Same-transaction events in one batch, terminal conflicts, refund legality, lower-rank late event, stuck/unstick with historical flag, replay. |
| 3.4 | Gold 1m/5m metrics and partner degradation with hysteresis | event-time windows, denominators, baseline, SLO | Volume gates, 90% threshold / 8-point drop, two recovery windows, freshness separated from lateness. |

3.2 depends on 3.1; 3.3 depends on 3.2; 3.4 depends on 3.3. All are Core.
Cloud deployment, orchestration and EOD reconciliation remain in later milestones.
Effort is intentionally relative: 3.1 medium; 3.2–3.3 large; 3.4 medium/large.
Watermark semantics and idle-source timer behavior are the main uncertainties.

## Checkpoint 3.1 implementation sequence

1. Define a strict consumer contract independent of the permissive simulator model.
   Keep raw payload and all Kafka lineage; accept additive JSON fields.
2. Implement a pure validator with stable error codes, timezone-aware UTC timestamps
   and nonnegative signed BIGINT money. Exercise it independently of Spark.
3. Add a Bronze `readStream` and `foreachBatch` callback. Persist the classified
   batch, count total/errors, write quarantine, then evaluate the circuit breaker.
4. If the gate passes, append valid rows to
   `s3a://silver/payment_events_validated`. This is internal staging, not the
   deduplicated `silver_payment_events_history` promised by the SRS.
5. Use Delta `txnAppId` + `txnVersion=batch_id` on each sink. Keep a stable app ID
   with a checkpoint. Verify retry after a partial write; no cross-table atomicity
   is claimed.
6. Test and record results, write detailed learning notes, then pause.

## Architecture decision log

- DECISION: Pydantic consumer validation inside a Python UDF for 3.1. Native Spark
  expressions avoid Python serialization and suit higher throughput, but strict
  JSON types and structured error reporting are clearer to test with Pydantic.
  At the configured baseline of ~5 events/s this is a reasonable learning trade-off;
  throughput remains unmeasured. Revisit during benchmark or if latency grows.
- DECISION: quarantine is committed before raising a circuit-breaker exception.
  Valid rows in the same failed batch are withheld. The failed batch must be retried;
  restarting with unchanged data and policy will intentionally fail again.
- DECISION: separate validated staging avoids exposing un-deduplicated records as
  final Silver history. It adds one intermediate table/read, to be evaluated in 3.2.
- DECISION: checkpoint and stable app ID define a retry lineage. Resetting a
  checkpoint requires a new app ID; it is a replay that may duplicate staging data.
  Event-ID deduplication remains 3.2 work.
- OPEN: SRS schema-breaking batch failures and physical Delta CHECK constraints
  remain separate work before the final Silver tables are accepted. Row-level
  contract errors in 3.1 are quarantined; this is not full NFR-DQ-02/Q34 completion.

## Project state

- Milestones 1–2: completed according to learner handoff.
- Milestone 3: in progress; checkpoint 3.1 code and automated validation complete.
- Evidence: Docker `dp-spark`, 55 tests passed (38 contract, 5 Spark/Delta integration,
  12 simulator regression); actual MinIO run processed 250 Bronze rows into 250
  validated rows, zero invalid. Restart with the same checkpoint succeeded.
- Learning notes and detailed evidence: [milestone_3_1_learning_notes.md](../../learning/legacy/milestone_3_1_learning_notes.md).
- Checkpoint 3.2 core implementation and validation complete: durable watermark
  journal, unique event history, late DLQ and idempotent history correction.
  Native bounded state-store benchmarking remains open; see
  [milestone_3_2_execution_plan.md](milestone_3_2_execution_plan.md).
- Evidence 3.2: 7 routing tests passed; updated policy test + 55 regression tests
  passed. Actual MinIO history has 250 unique events, unchanged version 0 after
  restart, and one COMPLETED journal row.
- Learning gate: pause at 3.2 and read
  [milestone_3_2_learning_notes.md](../../learning/legacy/milestone_3_2_learning_notes.md).
  Next checkpoint: 3.3 lifecycle/current-state, terminal lock and STUCK timers.
  Native state-store scale, schema-breaking batch failure and physical Delta
  constraints remain open before final Milestone 3 acceptance.

## Checkpoint 3.1 acceptance

- [x] Strict consumer validation preserves raw payload and Kafka lineage.
- [x] Exact 5%, minimum batch size, empty batch, malformed JSON and money boundaries tested.
- [x] Quarantine survives a circuit-breaker failure; valid output is withheld.
- [x] Idempotent retries and second-sink failure tested with real Spark/Delta.
- [x] Structured Streaming checkpoint restart tested.
- [x] Job executed against actual Bronze/MinIO and restarted with the same identity.
- [x] Detailed architecture/syntax learning note written; pause before 3.2.

## Reference

[Delta Lake idempotent foreachBatch writes](https://github.com/delta-io/delta/blob/v3.2.1/docs/source/delta-streaming.md).
Context7 served 3.2.1 as the closest indexed version to the installed Delta 3.2.0.

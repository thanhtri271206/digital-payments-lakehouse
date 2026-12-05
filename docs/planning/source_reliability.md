# P1.4 — Source failure and explicit replay contract

Kafka publication now returns success only when every input event has an acknowledged
delivery callback, no callback errors and no remaining messages after flush. The
producer requests idempotence and all in-sync acknowledgements, with a 10-second
message timeout and 15-second flush wait. Queue-full rejection retries only that
not-yet-enqueued event, at most three times with bounded polling. Flush also runs
after enqueue failure so a possibly acknowledged prefix is counted. A partial,
timed-out, missing-callback or pending result raises DeliveryError with safe counts.

These are per-event queue retry and delivery/flush bounds, not a global runtime SLO
for arbitrarily large inputs. No automatic whole-batch resend occurs. A timeout can
have an ambiguous delivery outcome. Idempotence applies to the producer session;
restarting and replaying may duplicate already-delivered events.

## Retain envelopes before publication

Use a new output path in an existing private directory:

```powershell
New-Item -ItemType Directory -Force data/outbox | Out-Null
& .venv-app/Scripts/python.exe -m simulator.payment_generator --n-tx 50 --event-outbox data/outbox/UNIQUE-RUN.json --kafka-topic payment.events.raw
if ($LASTEXITCODE -ne 0) { throw 'Publication failed; inspect delivery counts and retained artifact' }
```

This command requires broker connectivity. Follow the persistent-runtime runbook
to execute the simulator inside its internal network or explicitly configure a
reachable test broker. Do not publish blindly to a default host endpoint.

`--event-outbox` writes event envelopes with stable IDs after any requested G0
exports succeed and before Kafka publication. Creation is exclusive, flush+fsync
is used, and an existing path fails instead of being overwritten. An interrupted
write can leave an invalid artifact; read/validate it before replay. The format is
a JSON list of original envelopes, not a regenerated simulator timeline.

One explicit replay attempt, after reviewing partial-delivery and recovery scope:

```powershell
& .venv-app/Scripts/python.exe -m simulator.delivery --events data/outbox/UNIQUE-RUN.json --bootstrap REACHABLE-BROKER --topic EXPLICIT-REPLAY-TOPIC
if ($LASTEXITCODE -ne 0) { throw 'Replay incomplete; do not loop without diagnosis' }
```

Replay validates non-empty event/transaction IDs and preserves the retained
envelopes. It does not re-export G0, create a new checkpoint, register lineage or
magically deduplicate across producer sessions. Keep duplicates visible and use
the pipeline's stable event IDs and explicit run/replay namespaces.

## Required G0 and strict source reads

Requested G0 export is mandatory: filesystem, Parquet or object-store errors abort
the run before publishing Kafka. Object-store failure raises a generic exception
without endpoint/credentials/client error detail. Required export is not an atomic
transaction with Kafka: an export may already exist if later publication fails.

Bronze Kafka reads explicitly use `failOnDataLoss=true`. If source records needed
by an existing checkpoint have expired/deleted, fail rather than silently advance.
After a transient outage with retained offsets, resume the same checkpoint. For a
real gap, preserve the failed checkpoint, inspect earliest/source/retained Bronze
and outbox ranges, then choose an explicit replay namespace/checkpoint and verify
event-ID/history reconciliation. Do not delete checkpoints or disable strict loss
handling to obtain a green run. If neither source nor Bronze/outbox retains the
missing data, recovery cannot reconstruct unpersisted records.

## Repeat the isolated acceptance checks

```powershell
& .venv-app/Scripts/python.exe scripts/accept_source_reliability.py --output .tmp/UNIQUE-P14-RUN
if ($LASTEXITCODE -ne 0) { throw 'Source reliability acceptance failed' }
```

The helper creates a fresh Kafka broker/network without production mounts, stops
that broker, checks failed delivery, restarts it, replays three retained envelopes
and consumes matching IDs. A real Spark/Delta checkpoint consumes offsets 0–2;
only probe records before offset 6 are deleted, then resume from checkpoint offset
3 must fail for data-loss reason. It removes only its own broker/anonymous volumes/
network, retaining host evidence. No production records or checkpoint are deleted.

[Evidence](../evidence/P1.4/2026-12-03-source-reliability.md) ·
[Learning](../learning/P1.4/2026-12-03-source-reliability.md).

# Close a Batch or Session

Use after [batch execution](execute-batch.md), or after a scoped review/docs task.
A session may contain multiple batches when the user asked for a larger objective.

## Persist the evidence and learning checkpoint

- Record commands, timestamps, versions, inputs, outcomes and limitations using
  [the evidence template](../templates/evidence.md). Retain failed attempts; redact secrets/PII.
- Create one Vietnamese learning note per medium implementation batch under
  docs/learning/<milestone-id>/ using [the template](../templates/learning-note.md).
  If the work was operational diagnosis, teach the actual problem and code/config path.
  A documentation-only task may use a short explanatory note when it adds learning value.
- Create a short session/batch handoff under docs/planning/state/sessions/ using
  [the session template](../templates/session-record.md), linking evidence and notes.

## Reconcile progress without inflating it

Update the detailed phase, [roadmap](../../docs/planning/implementation_roadmap.md) and
[project state](../../docs/planning/state/project-state.md). Keep state compact; link history instead of
appending full transcripts. Only mark DONE after the milestone DoD and required checks.
A phase is DONE only when every mandatory milestone is DONE; historical evidence
does not become freshly verified merely because a helper found the file.

If interrupted: list exactly what changed, what ran, what remains unverified and the
safe next command/action. Do not lose partial work or restart completed discovery.
Do not advance past a failed dependency. Update environment blockers when rechecked.

## User-facing checkpoint

Lead with outcome, then summarize changed behavior, actual tests/results and limits.
Link the learning note and relevant evidence; mention key engineering decisions and
the next eligible task. Include model interview answers in the note, not only questions.
Do not require the user to read earlier progress messages to understand the result.

For default continuation, yield after the promised medium batch. For a larger explicit
objective, continue eligible batches after reporting. Stop dependent execution when a
real blocker, unavailable required resource or authorization boundary prevents progress;
name it precisely, without inventing an extra approval step.

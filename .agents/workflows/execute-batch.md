# Execute and Teach One Batch

Prerequisite: [session start](start-session.md) reconciled the current task.
For ongoing project implementation, use [the roadmap](../../docs/planning/implementation_roadmap.md)
and the exact active milestone, not a guessed next feature.

## Define the batch

Record the milestone IDs, dependency evidence, intended deliverables, applicable DoD
and planned checks. One medium milestone or 2–4 related small tasks is the normal
continuation unit, not a fixed file count or artificial time limit.
For a larger user-requested goal, split into these units and continue; checkpoints
are reporting/learning boundaries, not automatic requests for permission.

## Implement carefully

- Read the existing code/fixtures before editing. Reuse the valid Bronze/Silver work.
- Follow the selected stack, source contracts, grain, policy boundaries and replay rules.
  Do not introduce a tool, schema change, paid fallback or alternate architecture silently.
- For library/platform usage, resolve/query current Context7 docs as required by AGENTS.md;
  record version substitutions and useful primary references in the learning note.
- Preserve unrelated dirty work. Protect source data/checkpoints; do not use a reset or
  empty volume as a shortcut to a green demonstration.
- Explain meaningful discoveries and changes of direction during the work. Keep technical
  plans/status in English and user-facing explanation in Vietnamese.

## Verify what changed

Choose checks from actual behavior and risk, not a blanket "run everything" ritual:
unit/contract checks, appropriate Spark/Delta or service integration, rerun/recovery,
policy negative cases and regression of touched behavior.
Test a bug fix's failure case where practical, not only the expected happy path.
Required phase integrations must fail on setup/assertion errors rather than hide skips.

Inspect actual commands, exits, logs and skipped checks. A missing runtime or unstarted
test is BLOCKED/NOT_RUN, not a pass. Mocks verify deterministic controls, not live model
accuracy. Do not repeatedly broaden tests after relevant checks pass without a new reason.
Docs-only work needs reference/structure checks, not an invented runtime test claim.

## Review and teach

Review the diff for correctness, failure/retry behavior, scope, privacy and maintainability.
Resolve material findings or record them explicitly against the milestone/DoD.
Write evidence and a Vietnamese note using [the learning template](../templates/learning-note.md).
Cover actual code, theory, decisions, trade-offs, applicable alternatives, interview
questions WITH answers and related keywords. If blocked, document the diagnosis rather
than fabricating implementation explanations or claiming the milestone is complete.

Close the batch using [close session](close-session.md). For a default open-ended
continuation, deliver that completed batch and hand back with its learning material.
For a larger explicit objective, report this checkpoint and continue eligible work.

# Start a Project Session

## Inspect before deciding

1. Read [project state](../../docs/planning/state/project-state.md), [documentation map](../../docs/README.md),
   [roadmap](../../docs/planning/implementation_roadmap.md) and the active phase.
   Read [stack/rules](../../docs/planning/stack_and_rules.md) when selecting implementation/tests.
2. Inspect git status/diff and the target source/tests/config. Distinguish existing user
   edits from the task; do not reset, overwrite or commit them silently.
3. Check relevant environment/tool prerequisites. The [startup helper](../scripts/session-start.ps1)
   is read-only and can summarize paths/status/venv; it does not certify runtime health.
   Never dump .env, tokens, raw private data or unrelated local configuration.
4. Reconcile milestone evidence. The state file is a cache: if it disagrees with roadmap,
   code or fresh checks, record the discrepancy and repair status from evidence.

## Select the next task

- For "continue the project", select the earliest unfinished milestone whose dependencies
  can be satisfied, starting with a stale blocker diagnosis if applicable.
- Default batch: one medium milestone or 2–4 related small tasks in the active phase,
  with a concrete validation goal. Do not resume legacy checkpoint 3.3 ahead of P1/P2.
- If a blocker is still real, perform safe useful diagnosis/remediation already authorized;
  do not mark it passed or rerun the identical failure indefinitely.
- Honor the current user request. A review, planning or docs-only task does not authorize
  installing services or implementing the next phase. If explicitly asked for a larger
  objective, keep batching until that objective is met or an actual blocker prevents it.
- Resolve discoverable facts yourself. Ask only for a material missing decision/resource,
  with recommendation, rationale and meaningful alternatives.

## Opening update and execution handoff

Tell the user briefly: observed state, selected batch, intended result/checks and any
material constraint. Use [execute batch](execute-batch.md) for implementation, or the
requested narrower workflow. Do not ask generic "shall I proceed?" for already authorized
reversible work. Actual filesystem/network permissions and cost approvals still apply.

## Authority and loading order

Current user instruction > repository instruction/workflow > confirmed requirements and
selected execution baseline. Roadmap owns milestone progress; phase owns detailed DoD;
evidence supports claims; saved state supports resumption but never overrides them.
Read architecture/schema/review sections relevant to the selected batch. Archived
handoffs preserve history and do not authorize current scope changes.

Startup reports may reveal a broken venv or missing tool. Treat that as a diagnosis,
not permission to install packages, start Docker, call a model API or change billing.

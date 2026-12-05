# Mentor Operating Kit

[Repository entrypoint](../AGENTS.md) routes fresh sessions to this kit.
It is a set of agent instructions and read-only helpers, not a background service.
A compatible agent must read and follow AGENTS.md/the skill; files do not install a daemon.

## Use

- Ask: "Use $de-project-mentor to inspect current state and continue the next planned batch."
- Or: "Tiếp tục dự án theo roadmap; hoàn thành một batch vừa và viết learning notes."
- For a named target, include its milestone ID. The mentor still checks prerequisites.
- For review/planning-only requests, it loads state and stays within that requested scope.

## Parts

- [Mentor skill](skills/de-project-mentor/SKILL.md): reusable project continuation behavior.
- [Session start](workflows/start-session.md): inspect/reconcile before choosing work.
- [Execute batch](workflows/execute-batch.md): implement, test and explain a bounded batch.
- [Close session](workflows/close-session.md): persist evidence, notes and next exact action.
- [Current state](../docs/planning/state/project-state.md): compact advisory handoff, not a second roadmap.
- [Templates](templates/): learning note, evidence, session record and state format.
- [Documentation map](../docs/README.md): current authoritative and historical documents.

## Helpers

Read-only startup report:
`powershell -NoProfile -ExecutionPolicy Bypass -File .agents/scripts/session-start.ps1 -Format Json`

Documentation reference check:
`powershell -NoProfile -ExecutionPolicy Bypass -File .agents/scripts/check-docs.ps1`

Isolated helper regression checks (fixtures stay under ignored .tmp):
`powershell -NoProfile -ExecutionPolicy Bypass -File .agents/tests/mentor-helpers.tests.ps1`

The process-only ExecutionPolicy option does not change the machine's persistent policy.
If local policy still forbids scripts, inspect the workflow documents and use equivalent
read-only commands; do not weaken system policy. The startup helper does not run builds,
install packages, repair the environment, read .env values or call any external API.
Neither helper marks milestones DONE. Runtime validation is a separate execution task.

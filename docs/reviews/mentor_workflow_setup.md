# Mentor Workflow and Documentation Setup Review

Scope: repository agent instructions, mentor workflow, read-only helpers and documentation
organization. This is a tooling/docs batch, not execution of application milestone P1.1.

## Changes

- Root AGENTS.md routes new sessions to the mentor workflow and preserves Context7 rules.
- Existing de-project-mentor is revised, not duplicated into competing mentor agents.
- Start/execute/close workflows define evidence-driven continuation and medium learning batches.
- Templates cover theory, actual implementation/code, issues, decisions, trade-offs,
  meaningful alternatives, tests/limits, interview questions WITH answers and keywords.
- Writable state/session records live in docs/planning/state; protected .agents contains
  stable instructions and compatibility pointers, avoiding routine permission requests for progress updates.
- Two PowerShell helpers perform read-only startup inspection and documentation checks.
- Documentation moved into requirements, architecture, data, planning/phases, reviews,
  learning, evidence and archives; relative links were rewritten.

## Boundaries

No pipeline logic, data, checkpoints, dependency installation, model API or cloud service
was changed/exercised by this setup. Existing dirty source/tests are preserved.
The filesystem marks root .agents read-only; writes there require a scoped permission
override. Script execution uses a process-only policy option, not a persistent system change.

## Validation

Three PowerShell files parsed without syntax errors. An isolated fixture run passed
seven behavioral cases: valid-state resolution, read-only content preservation, missing
state, stale milestone, valid reorganized links, broken-link rejection and duplicate-ID
rejection. Fixtures are retained under ignored .tmp, not in project source data.

Command: PowerShell -NoProfile -ExecutionPolicy Bypass -File the mentor helper test
script, with ProjectRoot pointing at this repo and AgentKitRoot at the staged package.
The test script creates its own isolated git fixture and does not run pipeline code.

The bundled Python quick_validate.py was attempted against the revised mentor skill;
it exited 1 before validation because the venv launcher cannot find its base Python.
The helper checks frontmatter/name/description and references, but that is not a claim
that the bundled Python validator passed or that an independent LLM forward-test ran.

Post-install verification on 2026-12-03 (PowerShell 5.1), without ProjectRoot overrides:

| Command (prefix: powershell -NoProfile -ExecutionPolicy Bypass -File) | Observed |
| --- | --- |
| .agents/scripts/session-start.ps1 -Format Json | Exit 0; inspection COMPLETE; next P1.1; venv UNAVAILABLE, probe exit 103 |
| .agents/scripts/check-docs.ps1 | Exit 0; 53 Markdown files, 170 local links, 10 phases, 46 unique milestones, zero reference/structure errors |
| .agents/tests/mentor-helpers.tests.ps1 | Exit 0; all seven behavioral cases pass, including default-root invocations |

An earlier post-install invocation exposed an empty PSScriptRoot in a parameter-default
expression on this host. Root discovery now runs in the script body; regression tests
exercise the no-argument usage as well as explicit fixture paths. One staged test attempt
also used the .agents directory rather than its package parent as AgentKitRoot; that
fixture-copy invocation failed and was rerun with the documented package root.

Startup tool lookup found git; uv, docker, python, py and pwsh were absent from this
process PATH. This does not prove they are uninstalled. Git status succeeded while
warning that .pytest_cache could not be read. No dependency repair was attempted.
Sixteen scoped mentor files were installed and SHA256-verified; existing targets were
backed up under ignored .tmp. None of these checks is a fresh pipeline/integration test.

## Remaining project work

The roadmap remains at P1.1. Check actual runtime/tool availability at the next authorized
implementation session; do not turn historical checkpoint counts into fresh verification.

Learning note: [Workflow and documentation](../learning/mentor-setup/2026-12-03-workflow-and-documentation.md).

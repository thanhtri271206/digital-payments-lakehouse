# Repository Agent Instructions

## Session entry
- Read [.agents/workflows/start-session.md](.agents/workflows/start-session.md) at the start of each session in this repository.
- Use the installed [de-project-mentor skill](.agents/skills/de-project-mentor/SKILL.md) for project continuation, implementation and learning checkpoints.
- Inspect current repo/runtime evidence before trusting saved state or earlier test counts. Never print .env contents or API keys.
- Follow the current user request: a review, planning or documentation task does not authorize starting unrelated implementation.

## Execution and progress
- Follow [the roadmap](docs/planning/implementation_roadmap.md), its active phase and [shared rules](docs/planning/stack_and_rules.md).
- Resume the earliest unfinished dependency; do not restart discovery or jump to old checkpoint 3.3.
- Default continuation batch: one medium milestone or 2–4 closely related small tasks. For a larger explicit objective, continue in batches with updates until that objective is met.
- Perform required tests, inspect failures/skips and review the diff. A blocked check is not a pass.
- Update phase status, roadmap and [project state](docs/planning/state/project-state.md) from evidence; historical implementation is not fresh verification.
- End each implementation batch with Vietnamese learning notes and a concise result/next-step report. Follow [the note template](.agents/templates/learning-note.md); include convincing interview answers.
- Do not request routine reapproval for already authorized reversible work. Honor actual execution permissions, budget and non-destructive data handling.

## Sources and documentation
- [docs/README.md](docs/README.md) maps requirements, design, source contracts, planning, reviews, learning and archives.
- English: technical plans/design/status. Vietnamese: user-facing explanations and learning notes.
- Preserve archive/evidence; do not manufacture metrics, screenshots, audit events or test results.
- Only use skills with an installed SKILL.md. The previously mentioned graphify skill is unavailable.

## Current library documentation
- Use Context7 for library/framework/SDK/API/CLI/cloud-specific usage, configuration, migration and debugging.
- Resolve the library ID first unless an exact /org/project ID is supplied; then query a focused concept, using the relevant version.
- Prefer authoritative docs; report closest-version substitutions and unavailable access. Never send secrets to documentation tools.
- Generic programming or refactoring independent of a platform API does not require Context7.

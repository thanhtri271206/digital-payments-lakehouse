# Documentation Map

Use this index instead of scanning every document at session start.
The live agent entrypoint is [AGENTS.md](../AGENTS.md); the
[session workflow](../.agents/workflows/start-session.md) describes what to load.

## Authoritative working documents

| Area | Entry point | Authority |
| --- | --- | --- |
| Requirements | [SRS](requirements/srs.md) | Product behavior, confirmed choices and acceptance intent |
| Architecture | [Platform design](architecture/platform_design.md) | Components, boundaries, ADR reasoning and compatibility risks |
| Data contracts | [Synthetic catalog](data/synthetic_data_catalog.md) | Source/seed/derived datasets, schema, grain and relationships |
| Delivery/progress | [Roadmap](planning/implementation_roadmap.md) | Phase order, milestone statuses and current delivery gate |
| Selected tools | [Stack and rules](planning/stack_and_rules.md) | Stack, shared execution conventions and Definition of Done |
| Runtime setup | [P1.1 runbook](planning/runtime_baseline.md) | Locked app environment and isolated Java 17 Spark/Delta smoke commands |
| Test/CI boundaries | [P1.2 runbook](planning/ci_checks.md) | Unit/local Spark/external suites, strict failures and reproducible verification |
| State recovery | [Backup](planning/backup_restore.md), [service recreation](planning/service_recovery.md) | Preserve legacy data and verify named-volume clones before deployment migration |
| Runtime config | [Connection precedence](planning/runtime_configuration.md) | CLI/env/YAML contract, strict startup validation and Spark context identity |
| Persistent deployment | [Accepted local runtime](planning/persistent_runtime.md) | Scoped credentials, restored external volumes, network boundaries and safe continuation |
| Source reliability | [Failure/replay contract](planning/source_reliability.md) | Delivery accounting, required export, strict offsets and retained-envelope recovery |
| Catalog compatibility | [P1.5a reader gate](planning/catalog_compatibility.md) | HMS/PostgreSQL/Trino reading Spark Delta; candidate pins, limits and remaining gates |
| Authenticated reader | [P1.5b Trino gate](planning/trino_authentication.md) | HTTPS/password identities, engine row scopes, denials and correlated query audit |
| Transformation writer | [P1.5c dbt/Thrift gate](planning/dbt_writer_compatibility.md) | Incremental Delta MERGE, shared HMS/Trino readback, replay/recovery and writer-network isolation |
| Reviews | [System consistency review](reviews/system_consistency_review.md) | Findings and remediation targets; historical verification timestamps remain explicit |
| Session handoff | [Project state](planning/state/project-state.md) | Writable compact resume cache; reconcile against roadmap/code before acting |

## Learning, evidence and history

- [Learning index](learning/README.md): Vietnamese notes per implementation batch.
- [Evidence convention](evidence/README.md): reproducible commands/results, not fabricated success.
- [Archived milestones](archive/milestones/): previous implementation instructions and evidence;
  they do not supersede the current roadmap.
- [Archived discovery assessment](archive/discovery/ai_governance_scope_assessment.md):
  earlier recommendations, preserved for traceability.
- [Course reference](archive/reference/se373_analytics_agent.md): non-binding historical material.

## Placement and maintenance

Keep requirements, design and progress separate. Link shared definitions rather than
copying a stack or acceptance table into every note. Put new milestone detail in its
phase file; update the roadmap summary and state handoff after verified progress.
Keep current state small and add one session record/note per batch instead of an
ever-growing transcript. Archive superseded material; do not overwrite old observed results.

The prior flat docs and milestone paths were moved into these categories with their
links updated. No source data, checkpoints or runtime implementation were moved.

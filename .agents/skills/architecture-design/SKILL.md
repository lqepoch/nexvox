---
name: architecture-design
description: Change a trust boundary or package dependency in NexVox.
---

# architecture-design

- **Use:** Change a trust boundary or package dependency.
- **Inputs:** audit snapshot, affected ADR, contract and owners.
- **Steps:** Before any PR implementation, apply the [architecture gate](../../../docs/development/workflow.md#architecture-gate-before-implementation) on fetched main: name the consumer, trace the mounted path and ownership, compare pinned native/reuse/refactor/removal, then record the selected contracts, failure/resource/security implications, migration and measured acceptance. Update the ADR for material cross-boundary changes.
- **Checks:** Justify rejected alternatives, public and persisted migration, package and authority direction, and what remains unproven.
- **Output:** Architecture/ADR patch and links to implementation gates.
- **Tests:** review references/negative invariants before production code.
- **Risk / prohibited:** Don't create empty packages or implicit AWS commitments.
- **Reference:** https://go.dev/doc/modules/layout

---
name: architecture-design
description: Change a trust boundary or package dependency in NexVox.
---

# architecture-design

- **Use:** Change a trust boundary or package dependency.
- **Inputs:** audit snapshot, affected ADR, contract and owners.
- **Steps:** Re-fetch main; map the actual mounted path, provider and lifecycle ownership. Compare retain, refactor and replace; document shared application contracts, tenant boundaries, migration, no silent fallback and rollback before code. Phase 3 decisions live in #244 and ADR-0019.
- **Checks:** Review dependency direction, access boundaries and measurable acceptance.
- **Output:** Architecture/ADR patch and links to implementation gates.
- **Tests:** review references/negative invariants before production code.
- **Risk / prohibited:** Don't create empty packages or implicit AWS commitments.
- **Reference:** https://go.dev/doc/modules/layout

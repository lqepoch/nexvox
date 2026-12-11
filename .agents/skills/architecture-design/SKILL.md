---
name: architecture-design
description: Change a trust boundary or package dependency in NexVox.
---

# architecture-design

- **Use:** Change a trust boundary or package dependency.
- **Inputs:** audit snapshot, affected ADR, contract and owners.
- **Steps:** Map existing dependencies and define authoritative data; compare alternatives and capture fallback.
- **Checks:** Review dependency direction, access boundaries and measurable acceptance.
- **Output:** Architecture/ADR patch and links to implementation gates.
- **Tests:** review references/negative invariants before production code.
- **Risk / prohibited:** Don't create empty packages or implicit AWS commitments.
- **Reference:** https://go.dev/doc/modules/layout

---
name: dependency-upgrade
description: Move pinned upstream versions in NexVox.
---

# dependency-upgrade

- **Use:** Move pinned upstream versions.
- **Inputs:** go.mod/sum, changelog and security advisory.
- **Steps:** Check minimal supported Go, changed API/contracts and lock provenance.
- **Checks:** Review license, SBOM and rollback; no blind updates.
- **Output:** Version diff and compatibility report.
- **Tests:** build/race/protocol test pinned candidate.
- **Risk / prohibited:** No vendor edits or silent prerelease switch.
- **Reference:** https://go.dev/ref/mod

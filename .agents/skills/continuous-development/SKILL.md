---
name: continuous-development
description: Resume a scheduled NexVox lane in NexVox.
---

# continuous-development

- **Use:** Resume a scheduled NexVox lane.
- **Inputs:** latest issue/PR plus lease, blockers and checkpoints.
- **Steps:** Re-fetch remote main/PR/CI, read #380 and its currently eligible child, relevant existing owners and ADR/Skills, and renew the single main-thread worktree lease. Advance one reviewed production-integration slice; finish and immediately pick up the next eligible dependency. Record blockers and proceed with another lane.
- **Checks:** Avoid duplicate work; transition only after evidence; use 5-minute check as backlog wake.
- **Output:** Persist milestone/blocked reason and next dependency.
- **Tests:** Check tests continue across wake.
- **Risk / prohibited:** No unrelated projects, paid AWS or duplicate runners. Stop new World-history/bookmark and logical-census work in Phase 3; preserve prior proof.
- **Reference:** https://docs.github.com/en/issues/tracking-your-work-with-issues

---
name: continuous-development
description: Resume a scheduled NexVox lane in NexVox.
---

# continuous-development

- **Use:** Resume a scheduled NexVox lane.
- **Inputs:** latest issue/PR plus lease, blockers and checkpoints.
- **Steps:** At each wake re-fetch remote main and exact PR/CI state, then continue #417 product work in the same main-thread worktree. Prioritize #418–#420, followed by #421–#423 as dependencies allow; preserve #380 acceptance. Follow the [two-stage review](../../../docs/development/workflow.md) and change lanes on concrete blockers.
- **Checks:** Prioritize 70% new products, 20% necessary architecture/production/performance, 10% maintenance across rounds. Report actual client evidence and keep readiness gates open. Wakes do not require a commit or PR.
- **Output:** Persist milestone/blocked reason and next dependency.
- **Tests:** Check tests continue across wake.
- **Risk / prohibited:** No unrelated projects, paid AWS, duplicate runners or repetitive isolated maintenance without a verified reason.
- **Reference:** https://docs.github.com/en/issues/tracking-your-work-with-issues

---
name: continuous-development
description: Resume a scheduled NexVox lane in NexVox.
---

# continuous-development

- **Use:** Resume a scheduled NexVox lane.
- **Inputs:** latest issue/PR plus lease, blockers and checkpoints.
- **Steps:** Renew leases for active scoped tasks; complete and immediately dispatch next eligible issue.
- **Checks:** Avoid duplicate work; transition only after evidence; use 5-minute check as backlog wake.
- **Output:** Persist milestone/blocked reason and next dependency.
- **Tests:** Check tests continue across wake.
- **Risk / prohibited:** No unrelated projects, paid AWS or duplicate runners.
- **Reference:** https://docs.github.com/en/issues/tracking-your-work-with-issues

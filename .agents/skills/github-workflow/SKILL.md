---
name: github-workflow
description: Claim, review or merge a tracked issue in NexVox.
---

# github-workflow

- **Use:** Claim, review or merge a tracked issue.
- **Inputs:** latest main, branch/rules, issue and proof.
- **Steps:** Use independent worktree, use PR and check required results.
- **Checks:** Verify head/base and authorized scope and clean up owned branches only.
- **Output:** PR link with checks and commit.
- **Tests:** CI facts or explicitly unrun status.
- **Risk / prohibited:** No force push or protection changes.
- **Reference:** https://docs.github.com/en/repositories/configuring-branches-and-merges-in-your-repository

---
name: github-workflow
description: Claim, review or merge a tracked issue in NexVox.
---

# github-workflow

- **Use:** Claim, review or merge a tracked issue.
- **Inputs:** latest main, branch/rules, issue and proof.
- **Steps:** Keep one main-thread worktree; fetch latest main and read the owning issue, recent/active PRs and applicable workflow paths. Link the pre-code gate and full-diff self-review in each PR, and require all applicable exact-head checks before merge.
- **Checks:** Verify base/head and authorized scope, hosted/native evidence, and actual squash/merge result on main. Do not submit PRs merely for cadence.
- **Output:** PR link with checks and commit.
- **Tests:** CI facts or explicitly unrun status.
- **Risk / prohibited:** No force push or protection changes.
- **Reference:** https://docs.github.com/en/repositories/configuring-branches-and-merges-in-your-repository

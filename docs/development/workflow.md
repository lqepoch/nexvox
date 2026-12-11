# Development workflow

Architecture must be reviewed before business source. Source of truth: open issues, actual PRs, reports, and latest main. Claim one scope with an issue/branch/worktree and owner + heartbeat. Only the root closes milestones. Parallel tasks have disjoint file ownership; the root reconciles integration. On contention or stale work, inspect Git state and stop duplicate writes. Keep blocker, evidence, owner, next independent task. Never create meaningless commits to satisfy cadence.

Use format, test, vet, race and warranted integration/security/perf evidence; log commit/environment/result/skip reasons. Do not deploy, create paid AWS resources, alter branch safeguards, or use pretend results. Protected branches only receive approved PRs.

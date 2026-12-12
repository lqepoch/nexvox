# Development workflow

Architecture must be reviewed before business source. Source of truth: open issues, actual PRs, reports, and latest main. Claim one scope with an issue/branch/worktree and owner + heartbeat. Only the root closes milestones. Parallel tasks have disjoint file ownership; the root reconciles integration. On contention or stale work, inspect Git state and stop duplicate writes. Keep blocker, evidence, owner, next independent task. Never create meaningless commits to satisfy cadence.

Use format, test, vet, race and warranted integration/security/perf evidence; log commit/environment/result/skip reasons. Do not deploy, create paid AWS resources, alter branch safeguards, or use pretend results. Protected branches only receive approved PRs.

## Architecture gate before implementation

Record this review in the issue or a linked architecture note **before** writing implementation code. A contained change can use one short review; a cross-boundary change requires a design or ADR and a migration plan.

1. **Current state:** identify exact `main`, the mounted entry point, module/data owners and current evidence. Distinguish implemented-and-mounted, fixture-only, unmapped, and intentionally out of scope.
2. **Alternatives:** compare keeping the current boundary, changing it in place, and replacing or removing it. Say why the chosen shape fits better and who owns each file or contract. Existing architecture is not a constraint on a justified refactor.
3. **Invariants:** record authorization, tenant isolation, compatibility, bounded memory/work, concurrency, lifecycle, dependency failure, diagnostics and durability where relevant. Identify changes that require new approval or unavailable environments.
4. **Migration and verification:** define coexistence or cutover, rollback or withdrawal of guarantees, ordinary real entry-point tests, and evidence limits. Do not design compatibility or rollout around unverified behavior.
5. **Review outcome:** record the selected option and why, under the same tracked issue. Only then start implementation. Reopen the review before following a materially different scope uncovered in testing.

[The Centrifugo OSS/PRO reference matrix](../architecture/centrifugo-reference.md) is a planning input, not a dependency, waiver, or parity claim.

## Reproducible foundation check

Use Go 1.27.5 or the approved patched successor and configure writable Go build/module caches in sandboxes. Install it from the official Go release with its published checksum. Run `make check` (format, vet, standard and race tests, module verification) and run `go run golang.org/x/vuln/cmd/govulncheck@v1.11.0 -test ./...`. Protected-branch and hosted CI results must be read separately from local proof.

The current architecture check rejects direct AWS/transport imports in domain and application services, and only the designated realtime adapter may import the upstream Centrifuge server library. Add direction tests for new boundaries. Runtime integration, secret scanning setup, dependency-review/SBOM, format compatibility, load and paid environment gates are tracked separately; the initial CI does not imply these have run.

Toolchain decision: the initial scanner reported an uncalled Go 1.26.12 standard-library advisory (GO-2026-7038). JSON is planned for request processing, so the baseline is pinned at the fixed 1.27.5 rather than importing a known vulnerable future path.

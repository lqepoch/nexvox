# Development workflow

The same main thread owns one dedicated worktree, one item of implementation scope, and the final review. Before each PR, fetch remote `main` and examine the real open issues, active changes, recent relevant PRs, and ADRs. Stop duplicate implementation rather than adding another owner or compatibility layer. Keep a blocker and its evidence on the existing issue, then take an independent product slice if that blocker can wait. A recurring wake is not a deadline for a commit or PR.

Under [#417](https://github.com/lqepoch/nexvox/issues/417), plan across rounds for approximately 70% new products, 20% architecture/production/performance work, and 10% maintenance. Legitimate security, reliability, and production blockers may take precedence. Reuse the existing owners under #380, #235, #203 and #246. For a new feature, trace the useful player/developer/operator journey through its actual domain and application rules, storage and authority, formal runtime and API, and native realtime or SDK/client integration where relevant. Cut layers that have no purpose. A passing unit test, an Emulator-only handler, an empty interface, a dormant flag, or a mocked UI is not an end-to-end feature.

Do not deploy, use unapproved cloud resources or paid dependencies, change branch safeguards or invent test results. Test AWS integrations with the approved owned AWS Emulator path when real AWS is not authorized. Use normal PR review and required checks; no bypass.

## Architecture gate before implementation

Record the decision in the owning issue or a dated linked architecture note **before business code**, and keep the reviewed commit and links with the PR. A contained change can use a short review with relevant risks and evidence. Cross-boundary or material design changes require a new or updated ADR and a cutover/rollback plan. Reopen the gate when the implementation reveals a material scope change.

1. **Consumer and outcome.** Name the player, game developer or operator, the workflow they cannot complete now, the proposed user-visible result, and what is out of scope. A necessary defect fix names the concrete failure, impact and reproduction instead.
2. **Current system.** Identify exact remote `main`, relevant issues/PRs/active work and ADR decisions. Trace the actual mounted call path, dependency direction, owner of data and authority, and lifecycle. Distinguish formal entry points from test fixtures and unmounted code.
3. **Alternatives and decision.** Check the pinned native library or approved provider, then compare reuse, extending the current owner, refactor/removal, and deferral where it is real. Explain selected and rejected paths using evidence, including historical reasons, growth limits and ongoing maintenance costs. Do not invent alternatives.
4. **Contracts and state.** Write the API and protocol semantics, types, storage keys/indexes and owner, consistency and visibility, permissions and tenant boundaries, idempotency, error handling, retry/failure recovery, resource ownership/release and shutdown. Protect previously persisted data and versioned public contracts; do not preserve obsolete internals by default.
5. **Load and risk.** Identify concurrency and hot keys, bounded work/queues/memory, network and storage amplification, cost, degradation, abuse/privacy, security and shared runtime impact. Give bounds or say how they will be measured. Keep explicit blockers and permissions separate from design choices.
6. **Migration, rollback and proof.** Name how callers adopt or roll back, exact negative and failure cases, and measurable expected outcomes from the entry point people use. Identify real-client/engine/provider, performance and native-platform evidence still needed and what cannot be claimed now. Include the selected data and legacy cleanup strategy.

See the [Centrifugo feature matrix](../architecture/centrifugo-feature-matrix.md) as a planning reference, not a dependency, license waiver, or parity claim.

## Independent post-implementation self-review

After writing the change, perform a fresh pass over the complete diff against the approved base, including tests, configuration, migration and deletions. This is an independent pass by the same main thread; it is not a second coding agent or a substitute for repository review requirements.

- Trace actual inputs through authority, lifecycle and the real entry point. Check failure and cancellation, races, duplicate/retried requests, tenant isolation and leakage, schema/cursor compatibility, resource bounds, cleanup and dependencies. Confirm the code follows the approved design and has not introduced a parallel service, unnecessary wrapping, unused code, unintended coupling or copied functionality.
- Record changes made after self-review, unresolved items and rollback. Recheck the same diff if the head changes. The PR must describe a coherent delivered capability, a demonstrated defect fix, or an explicit engineering requirement with verifiable value; no cosmetic work for cadence.
- Record exact source SHA, environment, checks and measured effects, plus actual skips and blockers. Format, vet and race are baseline where relevant. Use real entry-point and client integration, and performance/load evidence for affected paths; cross-builds are not native runs. Fixture/Emulator evidence does not certify production or an engine.
- Verify expected base/head, required and applicable triggered CI on the exact head, and actual merge result on main. Do not merge a different head or infer green from earlier workflow runs.

## Reproducible foundation check

Use Go 1.27.5 or the approved patched successor and configure writable Go build/module caches in sandboxes. Install it from the official Go release with its published checksum. Run `make check` (format, vet, standard and race tests, module verification) and run `go run golang.org/x/vuln/cmd/govulncheck@v1.11.0 -test ./...`. Protected-branch and hosted CI results must be read separately from local proof.

The current architecture check rejects direct AWS/transport imports in domain and application services, and only the designated realtime adapter may import the upstream Centrifuge server library. Add direction tests for new boundaries. Runtime integration, secret scanning setup, dependency-review/SBOM, format compatibility, load and paid environment gates are tracked separately; the initial CI does not imply these have run.

Toolchain decision: the initial scanner reported an uncalled Go 1.26.12 standard-library advisory (GO-2026-7038). JSON is planned for request processing, so the baseline is pinned at the fixed 1.27.5 rather than importing a known vulnerable future path.

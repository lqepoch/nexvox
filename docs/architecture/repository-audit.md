# Initial repository audit

Snapshot 2026-12-11: public `lqepoch/nexvox`, default and sole branch `main`, sole `Initial commit` `f897339b1c8c05563fb6567d6c5e780358793622c87667cb92ed4d356989481e` (64-digit OID). Untruncated tree had `README.md` only (8 bytes). No open issues or PRs at snapshot. No tracked business code, Go module or lockfile, tests, CI YAML, license, security policy, AGENTS or Skills. Actions read endpoint was unavailable, so prior run history is not independently verified. No application build or capacity baseline exists. Epic #1 opened after snapshot. Preserve initial default branch protection; doc-only architecture should go through a PR before the business phase.

## Phase 2 baseline: production reachability

The Phase 1 merge of the local Valkey handoff rehearsal (#146) is the
integration baseline, not proof of a hosted system.

| Boundary | At that baseline | Next gate |
|---|---|---|
| Service process | Only `cmd/nexvox-local` starts the composed synthetic REST/WebSocket path. It owns the listener, polling, admission, one diagnostics pump and bounded draining. | Introduce `cmd/nexvox` with explicit mode and reuse that composition, then wire real provider dependencies with no local fallback. |
| AWS startup | Production preflight, startup coordinator, game-server lifecycle, Cognito/JWKS, Valkey and DynamoDB exist in packages with different evidence boundaries; they are not the public production call graph. | Establish reviewed authority, provider ownership, redacted dependency errors and real readiness before enabling nonlocal modes. |
| Durable dispatch | Application dispatch directly consumes `memory.Claim`; send reaches into dispatch for publication encoding. DynamoDB's known-key operations do not establish a scheduled dispatch authority. | Share the existing codec first, then decouple claim/settlement without widening storage authority or activating unfinished discovery. |
| Valkey | Three real local TLS primaries and the planned cold application restart were verified. Retained instance CONNECT success followed by SUBSCRIBE disconnect does not identify the failure's cause. | Follow pinned upstream source and reproducible evidence; do not substitute restart or test relaxation for diagnosis. |
| Channels and capacity | World route and initial guild policy exist. Channel types and security policy are incomplete; 50,000 logical users are not live connections. | Integrate typed channel and message policy, then prioritize real 10,000 and 30,000 connection gates. |

Retain proven tests and existing architecture; do not expand parallel
simulation, diagnostics tooling or empty abstraction packages instead of
completing a runnable path. See [modular monolith](../adr/ADR-0004-modular-monolith.md).

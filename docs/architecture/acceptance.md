# Release evidence and gate matrix

Architecture gate: approved boundaries, docs, decisions, call flow and runnable test plan, no business source. Local gate: enforce deny by default; tests for wrong tenant, scope, expiry, replay, membership revision, block/send and history/recovery. Adapter gate: real local multi-node Valkey, storage and SDK contract tests, then explicitly approved AWS isolated environment. Protocol gate: real browser/C++/C# cross-client tests; interop SDK claims tied to executed reports. Operational gate: actual failure tests, RTO/RPO, dependency scans, rollback, SBOM and confirmed project/license terms. Production candidate requires all scoped features and evidenced performance, coverage and security checks. Each report names commit, environment, actual executed tests and skipped proof; no silent fallback or fake CI approval.

## Phase 3 activation and evidence

| Gate | Minimum evidence |
| --- | --- |
| Shared runtime | Formal command assembles the same application core as the test host. Missing/invalid/unready dependency or protection fails before traffic. A test fixture cannot silently select memory, mock identity or a local broker in production. Real listener, ready, drain and close behavior exercised. |
| Retained Valkey | Exact owned TLS topology change without restarting all applications; account for original connections/subscriptions, a fresh subscription on the retained process, unchanged-route and fresh-host controls, and exact post-change deliveries, losses/duplicates and documented observational limits. |
| Unified channel and message | Exact actor, tenant and scope deny-by-default; stale owner/membership/grant fails; real legacy JSON/Protobuf and scoped typed-route contract regression. Fast publication and durable acceptance remain separate; cover provider ambiguity, retry/replay and compatibility. |
| Private conversation | Real bilateral permission/block tests across accept, offline persistence, each history/read/list issue and final release. A broker acknowledgment or bookmark is not a read receipt; count bounds and semantics explicitly tested. |
| AWS/GameLift | Auditable fail-closed configuration and package; real local approved providers and genuine approved hosted acceptance recorded separately. Establish credentials, permissions, startup and shutdown lifecycle, discovery and migration; no undeclared resource creation or billing. |
| Capacity | Formal runtime, separate owned generators where required, real 1k then 10k then 30k connections, metrics for CPU/RSS/GC/pprof/P99, offered ingress and reconciled delivery plus faults. Do not extrapolate or publish idle/simulated counts as delivery evidence. |
| Engines | Real Unreal Plugin and Unity UPM packaging, target runtime/engine version, reconnection, token renewal, subscription continuity, event dispatch to main thread and examples; ordinary .NET and protocol tests are supporting evidence only. |

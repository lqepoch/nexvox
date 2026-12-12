# Dependency and workstream graph

Phase 1 established the modular monolith, standalone local path, pinned
providers and boundary tests. See the [repo audit](repository-audit.md) for
the distinction between a verified component and a mounted runtime.

## Phase 2 production integration

1. **P0, in parallel:** explicit command and shared composition; simplify the
   app's codec and outbox dependency boundaries; establish causes of the
   retained-host Valkey handoff failure; define and wire typed channel and
   message policies. The cold restart rehearsal is not the retained-host fix.
2. **P0:** real Cognito-backed sessions and revocation; dynamic channels;
   A live / B recoverable / C durable message classes; Valkey and DynamoDB
   registered as mandatory where configured. Keep durable authority and
   bounded discovery gates before enabling scheduled dispatch.
3. **P0/P1:** full governance, GameLift and supported deployment artifacts,
   Unreal, Unity and developer API. Prove engine- and provider-specific
   compatibility independently; no authorized cloud spend is implied.
4. **P1:** realistic network load (10,000, then 30,000 connections before
   further targets), actual performance bottlenecks, failover, security and
   release gates. Prior logical census is a model, not a network result.
   Pause freestanding diagnostics expansion; wire existing diagnostics.

Each change has one exclusive file owner, an issue, an isolated branch and
worktree, a precise acceptance test and explicit evidence gaps. Use the
[workflow](../development/workflow.md) and [monolith decision](../adr/ADR-0004-modular-monolith.md).

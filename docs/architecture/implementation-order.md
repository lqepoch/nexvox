# Dependency and workstream graph

Phase 1 established the modular monolith, standalone local path, pinned
providers and boundary tests. See the [repo audit](repository-audit.md) for
the distinction between a verified component and a mounted runtime.

## Current production convergence and release qualification

Follow the [#380 closure plan](https://github.com/lqepoch/nexvox/issues/380)
and its seven acceptance packages, starting with
[#381 shared runtime](https://github.com/lqepoch/nexvox/issues/381).
The [#244 implementation evidence](https://github.com/lqepoch/nexvox/issues/244)
and [shared composition decision](../adr/ADR-0019-shared-production-composition.md)
still apply. Use the main thread and one dedicated worktree. A held gate
does not authorize expanding emulator-only features or launching parallel
implementation owners.

The dependency order is:

1. **P0-01:** extract production and devhost shared application composition; keep formal lifecycle and no fallback.
2. **P0-02:** retained-instance Valkey recovery ([#147](https://github.com/lqepoch/nexvox/issues/147)), in parallel with composition; changed topology, intact old sockets and fresh routes have distinct evidence.
3. **P0-03/P0-04:** unify channel definitions and message policies below profile entry points. Preserve existing distinct wire and reliability contracts until the migration is proved.
4. **P0-05:** connect bilateral private authority, durable acceptance, offline history and conversations. Do not infer unread or delivery from a marker or a broker reply.
5. **P0-06:** assemble the approved production provider chain, release package, migrations, discovery and drain. Keep managed calls and spend separately gated.
6. **P1:** qualify formal systems at 1,000, 10,000 and 30,000 real WebSockets in order. Verify Unreal and Unity deployment artifacts in their actual engines. Do not expand logical simulations.

Pause new local World history/bookmark and detached framework increments; preserve merged sound evidence. A single dependency blockage must not stall any independent reviewed lane.

## Phase 2 production integration (historical)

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

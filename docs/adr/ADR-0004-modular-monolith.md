# Modular monolith

Status: accepted for Phase 2 integration; deployment modes require their own acceptance evidence.

## Decision

Use one Go service command, `cmd/nexvox`, with an explicit runtime mode. Keep
`cmd/nexvox-local` as a development-only wrapper around the same local
composition; do not copy chat handlers, authorization, dispatch, or lifecycle
to the new command. The initial `local` mode accepts only the existing
owner-only synthetic fixture on literal loopback. The command has no implicit
mode and refuses every unintegrated mode before parsing fixture data, binding
a listener or starting a worker. Do not reinterpret this guard as a production
configuration validator.

`internal/platform/devhost` owns the existing local process resources and
single English diagnostics pump. `internal/app/localchat` remains the local
application assembly. Dependency readiness is presently local only. Production
composition will use the existing validated preflight and startup/lifecycle
contracts after authority and required provider adapters are integrated. Each
deployed profile must explicitly supply its required identity, policy,
storage, broker, and host process/edge dependencies before admission.
No synthetic identity, in-process storage or broker fallback in an AWS profile.

## Consequences and acceptance

1. Verify the same owned loopback HTTP receipt, WebSocket publication, probe
   behavior and clean shutdown through both commands without claiming AWS.
2. Remove application imports of concrete storage and sibling encoders in
   scoped changes; retain end-to-end behavior and safe storage semantics.
3. Admit standalone or GameLift modes only after their dependencies, real
   startup/readiness, authority and shutdown are tested. Do not ship two
   different business cores or treat local probes as broker readiness.

See [implementation order](../architecture/implementation-order.md) and
[deployment](../architecture/deployment-architecture.md).

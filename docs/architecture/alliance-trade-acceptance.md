# Alliance and Trade channel acceptance (held)

The target lists Alliance and Trade as separate channel types. Their named
[policy tests](../../tests/integration/channelpolicy/matrix_test.go) use generic
world routes and synthetic grants. They do not implement either type. The Guild
membership prerequisite is not an Alliance contract or a Trade policy.
Implementation and activation stay held until each type has an approved
scope, ownership and authorization model.

## Required design objects

- An explicitly provisioned, immutable kind binding to a tenant-qualified
  canonical route, with a definition revision and lifecycle state. Never infer
  kind from a route name, silently retype a route, or fall back to a generic
  grant on missing classification. Keep existing route encoding unchanged
  unless separately versioned.
- An action matrix per kind for provision/change/archive and fresh
  subscribe/publish/history/recovery/presence. List every affirmative rule
  separately. Unspecified, absent, disputed or stale facts do not authorize.
- One coherent read from the owning authority, binding the verified actor,
  route, current definition and any required membership or grant revision.
  Game-server membership writes must verify scope, server generation and
  expected revision atomically; retain revocation evidence. A synthetic
  allowlist or cached grant is not a production authority.

## Open decisions and acceptance

| Kind | Open product decisions | Required evidence after decisions |
| --- | --- | --- |
| Alliance | Direct membership versus derived membership; who owns membership and group lifecycle; whether any same-tenant cross-world scope is permitted; exact per-action grants. | A positive approved Alliance case and an otherwise identical nonmember or other-Alliance denial. Show a committed membership removal or source-revision change and denial on fresh admission. If cross-world scope is approved, prove the exact approved boundary without broadening any unrelated world or tenant. |
| Trade | World and audience scope; who may publish, subscribe, list presence and read history; retention and rate limits where required. No commerce or paid privileges are assumed. | Prove the approved Trade action succeeds and a caller lacking that exact grant cannot use it. Prove other actions do not inherit it; an identically named foreign route remains isolated; grant revocation denies fresh requests. |

Both require explicit same-alias/different-kind and wrong-tenant/world tests,
default denial for missing/invalid/stale/archived state, and real owned wire
verification for each actually supported action. Report fresh admission
separately from established sockets, buffered frames and recovery; the
[active revocation draft](../adr/active-membership-revocation-draft.md) explains
why these are not equivalent. Do not claim fresh recovery works unless the
adapter passes and authorizes recovery intent.

The historical 50,000 logical simulated users or authorization checks were
separate local exercises, not 50,000 live sockets or per-kind production load.
Use the [capacity ladder](capacity-planning.md) for actual connection evidence.
No provider, deployment or live AWS claim follows from this supplement.
See also the [channel architecture](channel-architecture.md) and
[authorization decision](../adr/ADR-0011-channel-authorization.md).

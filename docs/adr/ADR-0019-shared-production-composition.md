# ADR-0019: One shared application core and explicit production composition

Status: accepted architectural direction under [Phase 3 #244](https://github.com/lqepoch/nexvox/issues/244). This decision defines ownership and release requirements, not an assertion that production is mounted. Current formal command mounts fixture-backed local and signed protected-emulator profiles, not a production profile. The repository includes tested adapters and an active retained-Valkey blocker ([#147](https://github.com/lqepoch/nexvox/issues/147)).

## Options and decision

- Reuse devhost directly in production: reject. It owns fixture decoding and synthetic dependencies that must never become silent provider defaults.
- Build a second production chat implementation: reject. This would duplicate channel policy, message semantics and transport/lease lifecycle.
- **Select a shared composition boundary below CLI/profile entry points.** Put application graph assembly, service lifecycle and required dependency validation under formal ownership. A production entry point supplies only audited actual providers, required scopes and credentials; devhost supplies fixture input and explicit test dependencies to the same core. Keep Go + embedded upstream MIT Centrifuge + AWS SDK. Do not maintain a fork, introduce a commercial runtime or infer managed readiness from a local adapter.

Production composes Cognito-backed identity, authoritative DynamoDB/Valkey, explicit typed channel/message policies, realtime admission and GameLift integration as required by an audited profile. Fail closed on absent/mis-scoped/unready mandatory capabilities, before accepting traffic. Never fall back to fake identity, memory storage or local broker. Keep test fixtures, adapter wiring, lifecycle and public/private data/control boundaries explicit. Preserve graceful admission close, discovery withdrawal, bounded draining and dependency cleanup; do not promise connection migration or active revocation merely from initiating a close.

## Migration and evidence

Extract only a reviewed common slice with meaningful owner and duplicate-code reduction, intentional compatibility or migration, and actual local command parity before replacing profile entry points. A public production profile must be independently gated; partial assembly that fails closed does not count as mounted production. Rollback withdraws any affected profile from service, then follows a verified prior configuration with the same auth/lifecycle guarantees; never trade safety for readiness. Apply the [release evidence matrix](../architecture/acceptance.md) and [implementation order](../architecture/implementation-order.md). Provisioning/billing and hosted tests require separate authorization.


## First convergence cut under #381

Both the local and protected profiles now consume the explicit
transport-host admission gate backed by the same lifecycle primitive. This is neither a
third lifecycle owner nor a new application API. It uses the same request
context and profile rejection callback; the guard's command lease ends
after the admitted handler returns, whereas an upgraded connection
continues to be owned by the application. Protected authority-driven request cancellation stays explicit:
the authority-coupled commands cancel their request context on owner
closure, but only handler completion releases the tracked lease. Authentication, policy, providers, probes, and
fixture types do not move into the HTTP admission boundary. No public
runtime profile is introduced. Restore profile-specific wrappers for
rollback without reopening admission after drain.

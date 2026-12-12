# ADR-0019: One shared application core and explicit production composition

Status: accepted architectural direction under [Phase 3 #244](https://github.com/lqepoch/nexvox/issues/244). This decision defines ownership and release requirements, not an assertion that production is mounted. Baseline: stock formal command currently has only the local profile; the repository includes tested adapters and an active retained-Valkey blocker ([#147](https://github.com/lqepoch/nexvox/issues/147)).

## Options and decision

- Reuse devhost directly in production: reject. It owns fixture decoding and synthetic dependencies that must never become silent provider defaults.
- Build a second production chat implementation: reject. This would duplicate channel policy, message semantics and transport/lease lifecycle.
- **Select a shared composition boundary below CLI/profile entry points.** Put application graph assembly, service lifecycle and required dependency validation under formal ownership. A production entry point supplies only audited actual providers, required scopes and credentials; devhost supplies fixture input and explicit test dependencies to the same core. Keep Go + embedded upstream MIT Centrifuge + AWS SDK. Do not maintain a fork, introduce a commercial runtime or infer managed readiness from a local adapter.

Production composes Cognito-backed identity, authoritative DynamoDB/Valkey, explicit typed channel/message policies, realtime admission and GameLift integration as required by an audited profile. Fail closed on absent/mis-scoped/unready mandatory capabilities, before accepting traffic. Never fall back to fake identity, memory storage or local broker. Keep test fixtures, adapter wiring, lifecycle and public/private data/control boundaries explicit. Preserve graceful admission close, discovery withdrawal, bounded draining and dependency cleanup; do not promise connection migration or active revocation merely from initiating a close.

## Migration and evidence

Extract only a reviewed common slice with meaningful owner and duplicate-code reduction, intentional compatibility or migration, and actual local command parity before replacing profile entry points. A public production profile must be independently gated; partial assembly that fails closed does not count as mounted production. Rollback withdraws any affected profile from service, then follows a verified prior configuration with the same auth/lifecycle guarantees; never trade safety for readiness. Apply the [release evidence matrix](../architecture/acceptance.md) and [implementation order](../architecture/implementation-order.md). Provisioning/billing and hosted tests require separate authorization.

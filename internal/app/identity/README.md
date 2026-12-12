# Cognito application authentication

A service owner supplies the trusted Cognito config and its independently approved local tenant, a canonical local identity resolver, refresh cadence, and bounded operation durations to `StartCognito`. Startup does not return an authenticator until the first issuer JWKS refresh succeeds. The service context owns periodic refresh; calls to `Authenticate` never initiate it. A refresh outage does not extend snapshot expiry. Closing stops admission, cancels active operation contexts, and waits for the refresh owner. The lower-level loader may finish an already-started bounded fetch after cancellation; it cannot admit work after closure.

The resolver receives only verified `(issuer, subject)`, never a request-selected tenant or provider custom claims. It must honor cancellation, use a trusted authoritative binding, and return the actual observation time and exclusive lease deadline. It must not relabel cached data with the request time. The authenticator checks the exact echoed identity, exact equality with the configured issuer tenant (even if a user ID is reused in another tenant), canonical local user ID, lease and observation freshness, then verifies the original credential against the current key snapshot again. The returned expiry is the earliest of token expiry, binding lease, and the configured observation age limit. No cached allow or fallback mapping is supplied.

A caller can adapt `Authenticated.Tenant`, `Authenticated.User.String()` and `Authenticated.ExpiresAt` to the existing verified-actor interface. That wiring, the authoritative storage adapter, managed Cognito configuration, local revocation policy, and channel membership checks are separate. This package's tests use local signed JWTs and synthetic clock/refresh/authority seams. The underlying HTTP loader has its own synthetic TLS tests; neither suite accesses managed AWS.

## Protected-session authority candidate

`NewProtectedSessions` accepts the existing Cognito account authenticator and a
separately owned session store. Credential exchange pins the approved tenant,
a configured NexVox issuer/audience class, and the exact independently provisioned
account, character, world, generation and binding revision. A requested
character is only a selection hint. An accepted exchange returns a canonical
32-byte opaque bearer once, with no exposed fields; the session table receives
only its SHA-256 lookup key. Error and ordinary formatting paths do not render
the token. Ingress validates exact immutable claims and current authority, not
the claims in the original Cognito credential. The active session carries its
strict expiry; it does not guarantee the outcome of a later write or publish.

The optional DynamoDB adapter requires a dedicated authority table, not a
world-send table or role. Its `pk/sk` items are versioned `binding#<digest>/v1`
and `session#<digest>/v1`; account partitions are spread by a canonical digest
of tenant and account. A strong read locates the binding for exchange. One
transaction checks the current complete binding tuple and conditionally inserts
the session digest. Ingress uses a strong discovery read and one paired
transactional read of the exact session and binding items. The stored cleanup
TTL is not authorization. Expiry is checked before and after issuance and at
ingress with a process-local wall-clock high-water fence; the database is not
an exact real-time clock. No bearer is returned on an ambiguous or late write.

An independent authority owner must provision and maintain bindings and positive
monotonic generation/revision (no reuse, rollback or ABA after restore), define
issuance/rate/cardinality budgets, and own storage permissions, cleanup and
availability. The adapter does not provision, revoke, retry logical issuance,
or expose account writes. A generation advance invalidates old **issued**
sessions. It does not revoke a provider JWT or prevent an otherwise valid
provider token from requesting a new session under current authorization; a
separate trusted admission policy must specify restrictions on reissuance.

The checked-in guarded DynamoDB Local harness exercises real conditional
transactions and paired reads with test-generated RSA/JWKS, synthetic exact
bindings and an existing loopback REST consumer. It does not replace the
fixed production Cognito HTTPS loader or establish a managed Cognito service,
IAM or cloud acceptance. No production profile, session issuance endpoint, private delivery fence or
provider revocation is wired by this candidate.

An opt-in Centrifuge world adapter may use `ProtectedWorldConfig` with
`Bind: sessions.Bind` and its own trusted world/channel policy. This exclusive
configuration cannot accept legacy credentials, Trade/Alliance topics, or
an attached broker. Protected server-side publication remains disabled.
Connect stores a sealed reference, not the opaque bearer. Each fresh world
subscription must match the initial canonical tenant/world and revalidate the
exact issued session and current authority before asking current channel policy.
A renewed binding lease cannot extend the original connection deadline. This
is only a fresh admission check. It does not revoke a connected socket,
retract queued or delivered frames, add recovery, or wire a production mode.

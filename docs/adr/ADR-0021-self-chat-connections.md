# ADR-0021: Self-service chat connection ownership and observed-node coverage

- Status: Proposed, before implementation
- Baseline: b122fb1b1b987145c3b735c6c92dd837af1429428a93040f96c36348586f3e3e
- Acceptance packages: #418, #383, #235, #417; production qualification remains #380

## Consumer and exact outcome

An authenticated player signs in twice, sees their own active chat connections,
and asks the owning server to close one without closing another. The list is
not a list of Cognito sessions, devices, active GameLift sessions or other
players. It does not revoke an application bearer or force the account offline.
The release must exercise two real clients across two native nodes using the
formal authorized API and a typed SDK; the first controlled environment is
signed owned AWS Emulator with genuine Valkey and WSS.

## Existing boundaries and alternatives

The formal protected composition binds a sealed application session and the
existing account/current-character/world/generation/revision. The Centrifuge
adapter owns client lifetime and native UserConnections keyed by server-derived
tenant plus character. SessionRegistry holds bounded per-node admission state
and a fresh-generation latch; it is not a distributed listing store.
Current package boundaries keep AWS, Centrifuge and HTTP types in adapters.
Use pinned public Node.Info, directed Node.Survey and Hub.UserConnections for
observed nodes and app-eligible native sockets. The owning native client handles
targeted disconnect; the SDK does not send an upstream connection ID.

Reject mirroring sockets into a second DynamoDB/Valkey registry: it adds
writes, expiry, stale leases and rollout state without removing the need to
confirm transport ownership. Reject native fleet enumeration or a global
disconnect API: both exceed the self-service scope, and only UserConnections
bounds the in-node read by the authenticated character. A local-only inventory
would mislead players behind a load balancer. Native Presence/PresenceStats
belongs to later explicitly authorized channel activity, not own connections.
Its default Redis path materializes every presence row; native user mapping
can reduce network size but still needs TTL/write/expired-cohort validation.
The pinned process-wide Singleflight is not a scope boundary and remains off.

## Contract and authority

Expose protected, no-store, versioned HTTP inventory and disconnect entry
points in the formal shared host, not a mock or test URL. Bind only the
application bearer, never account/tenant/actor parameters. Revalidate current
binding before issuance and after reads; return an explicit unavailable signal
if the authority, transport or lifecycle cannot be verified. Requests and replies
have strict depth/size/device/page budgets. Return only an opaque reference and the server-observed UTC chat connection time; no player tokens, raw node/client
IDs, IPs, private metadata, credentials or game status. Paging is a stable
opaque order over the current results, not an atomic fleet snapshot. An empty
or partial inventory is never a claim that the player is truly offline.

Each node derives a stable short opaque handle using a process-owned random key
and the exact scoped native connection identity, with domain separation. A
handle is not authority. A different player or changed binding cannot match it;
one node can validate its own handles without a shared secret, raw client ID
exposure or a new store. The requesting formal host talks only to the deployed
Centrifuge controller/namespace already trusted for native control. Scope and
operation are typed, strictly parsed and versioned, not passed through from
a client; never transmit the raw bearer to broker peers. Each owner compares
the projected scope with the existing protected context and fresh local
registration, never enumerates other users or accepts an unscoped disconnect.
Malformed/foreign requests conceal whether the target exists. A disconnect
request acknowledged by its current owner is accepted, not physical closure
or token revocation; repeat requests are absence/no-op, never another socket.

## Resources, faults and rollback

Use directed native operations per observed node with an explicit small upper
bound, one bounded request deadline and capped per-node results. Reject or mark
partial on membership churn or missing replies; do not infer completeness from
the native returned map. Detect unavailable source rather than retrying a fanout
loop. Count verified eligible nodes separately from total configured fleet
readiness. Bound caller rate/parallelism using existing controls. Disconnect
is limited to one opaque live connection on the matching local owner; no
wildcard, bulk control, separate audit data store or new per-socket writes.
Careful expansion of cohort limits and costs requires actual measurements.

Roll cohort nodes before relying on cross-node inventory because old nodes
cannot answer the versioned operation. New clients interpret partial or
unsupported distinctly; stopping the capability or rolling back leaves
authentication, existing WSS, publication, storage and SDK methods unchanged.
No schema migration or new cloud resource required for this slice.

## Acceptance and exclusions

Use distinct device sockets on two independently started formal runtimes and a
real typed client. Show deterministic inventory/pagination, disconnect exactly
the selected native socket, retain the unrelated socket and messaging, and
show the next inventory. Test across stale current-session generations,
foreign tenant/account, invalid references, timeout, absent controller or node
and capability skew; assert no false offline/closure and stable resource
counts. Count bounded per-request control actions and replies, record actual
latency/reference size and qualifiable coverage. Production/managed broker and
GameLift are not established by local Emulator; Unreal and Unity certification
remains a separate #423 gate. Mutual-friend/game visibility and independent
user status are separate #418 contracts, not inferred from this slice.

The concrete v1 surface is `GET /v1/chat/me/connections` with optional
`pageSize` and an `after` reference (lexical continuation), plus
`POST /v1/chat/me/connections/{reference}/disconnect`. Connection references
are random-looking but are not credentials. The native connect reply carries the same opaque reference in optional `data.selfConnectionRef`, allowing a UI to mark the current device without exposing its native ID. A reconnect receives a new reference. The set is capped at eight
observed controller nodes and up to eight admitted sockets per node in
this response; overflow is partial, never an invented complete page.
A partial result cannot safely open a next page because unseen nodes
could sort below its cursor. No history retention or renamed public fields.

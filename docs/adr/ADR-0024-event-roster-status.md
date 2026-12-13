# ADR-0024: Bounded activity and connection observations for event members

- Proposed; based on #427 merge `29c9471485115146a3c83cb4056cfbed73fca51ad647e2fed63acecd3359b793`.
- Owners: [#418](https://github.com/lqepoch/nexvox/issues/418#issuecomment-7675103913),
  #383, #235. Existing self connection management remains #425.

## Meaning and scope

A protected player can request up to eight accounts selected from an existing
game-owned event roster. The active viewer and every returned member are
checked in two coherent transactions, around the cross-node observation.
Foreign and unassigned targets are omitted; a change to the disclosed facts
during observation fails closed. No friend graph, arbitrary user lookup,
connection handle, device data or gameplay presence is exposed.

Connection means a currently observed protected chat connection with a fresh
binding and local lease. The existing native node Survey dispatcher and registry
remain the owners; a dedicated bounded read-only batch returns flags, not raw
client IDs. Coverage is compared before and after collection. A missing result,
node uncertainty or a partial node response yields **unknown**, not offline.
Even complete observation reports **not observed**, not game logout.

Activity means recent confirmed event chat submission, not a socket heartbeat,
client timestamp or gameplay action. A small best-effort worker records a
namespace-isolated hash of the exact actor, event and authority versions using
the existing verified loopback TLS Valkey profile. Valkey's time gates writes
to at most one every 15 seconds per exact grant; observations expire after up
to 90 seconds. A missing observation is not proof of inactivity; a read
failure is unknown. Recording failure never instructs a client to resend a
confirmed message. Roster revocation and exact deadline checks do not depend
on TTL.

## Alternatives, resource limits and rollback

Do not build a second registry, count raw native channel presence as fully
authorized user status, or write heartbeat activity to durable storage.
Fanout is capped at eight known nodes and eight exact accounts per query.
Status has separate read-only local and remote admission budgets, so a busy
status reader cannot consume the existing self-disconnect slots.
The activity queue is bounded and uses one lifecycle-owned worker. The owned
profile opts in separately, so it can disable status without changing event
publish, history or connection APIs. No commercial dependency and no production
activation.

## Acceptance

Use the formal protected runtime on two owned nodes, signed official AWS
Emulator, TLS Valkey and the compiled client. Prove that a connected roster
member can have no observed chat, then a confirmed eligible chat becomes
recent. Stop a node without relying on cleared presence to show unknown
instead of offline. Revoke membership while the activity record still exists
and require no visible status. Retain prior self connection and event cutoff
proofs. Report fixture bounds instead of unmeasured production capacity.

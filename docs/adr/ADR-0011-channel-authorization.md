# Channel authorization

Status: Phase 1 decision retained. Phase 2 World/Trade increment proposed;
not activated by implementing domain values alone.

## Decision

Use one fail-closed policy entry for every action, game-authoritative
membership and monotonic invalidation. An asynchronous unsubscribe is not a
hard revoke barrier; established access needs its own generation fence.

## Phase 2 first vertical

- World and Trade are separate, explicitly provisioned kinds, each scoped to
  one tenant and logical world. The same display name or alias can identify
  separate kinds. The logical key is (kind, tenant, world, channel ID), not
  a display name or a broker string. A caller-selected kind only selects a
  candidate; it does not prove that a matching definition exists.
- The authority owns immutable key and kind, monotonic definition revision,
  and active/archive state. Provision and archive require a separately
  authorized service principal, exact world scope and expected revision.
  Archival never reassigns a key to a different kind or audience. A coherent
  authorization read must bind the exact current definition, actor, world
  and requested action. Unknown, stale, archived or disputed records deny;
  never fall through to legacy grants.
- Retain the existing World/Guild route bytes and meaning. New typed transport
  routes use a versioned namespace disjoint from legacy `world:`. Decode
  that namespace only to select a structural key, then resolve its exact
  definition through the authority. Both publish and subscribe use the same
  canonical adapter codec. No dual publish, automatic retyping, legacy
  fallback or migration of existing topics; a typed route is not a legacy
  route with a new name.
- Trade publish must pass a bounded independent rate policy, scoped at least
  by verified tenant, world and actor, separate from World quota and separate
  from permission. The initial transport can support only explicit Trade
  publish and subscribe grants. Deny history, recovery and presence until
  the adapter carries the action and the authority grants it independently.
  First delivery uses the Class A broadcast path, not durable acceptance.
- Alliance is next: direct member synchronization by the game backend, not
  inferred from Guild data. Use an exact authority-owned group and character
  binding with authorized writer generation and expected membership revision;
  default to no cross-world grant. This increment does not introduce or
  activate that kind.

## Integration gate

Bundle this domain change with a real composition before shipping: authorized
management, shared current authorization for send and subscription, and one
canonical topic codec. On an owned local deployment, prove that REST send
reaches a matching WebSocket, same-alias World and Trade and different
tenants/worlds stay separate, independent Trade rate exhaustion does not
consume World quota, and missing/stale/archived definitions deny without
legacy fallback. Demonstrate malformed wire keys and raw client publish
remain denied. Fresh admission evidence is not evidence about active
connections, buffered frames, future recovery, production or scale.

## First Alliance admission slice

The opt-in local runtime accepts direct membership deltas from one separately
verified game-server writer for an immutable exact Alliance definition. Its
epoch, assignment and account-to-character projection come from owner
configuration, never player or writer-supplied claims. Apply validates current
assignment before replay and commits each change set, receipt and revision
under the same owner. Fresh subscriptions consult that same authority.
`v1:al:` and the Trade transport share the typed decoder without changing
legacy World bytes or the common wire limit.

This local slice has no fanout permission for Alliance. An existing socket
may outlive a successful membership removal; publication and recovery stay
disabled until scoped active-session policy and shared authority can be proven.

## First typed Guild admission slice

Reuse the bounded local direct-membership owner for Alliance and Guild, but
select a fixed, distinct kind at construction. Group identifiers and
commands are kind-typed; writer identity/epoch, exact world/route, membership
revision, tombstones and replay receipts remain scoped to one owner. The
formal local Guild fixture provisions a separate game writer and explicit
account-to-character binding. The new `v1:gu:` namespace does not retype
the historical World-qualified Guild keys.

Typed Guild admission intentionally keeps publication, active-session
revocation and cross-world grants out of scope. The formal binary tests
join/remove and replay against both native WebSocket encodings while
a separate World route remains live.

## Typed transport registration

Local composition registers an explicit subscription owner by channel kind
in one immutable runtime snapshot. The existing v1 route plan still owns wire
encoding; a registration does not assign membership, permit publishing, or
enable history or recovery. Trade and System owners remain composed by their
corresponding services, not by external fixture registration. Protected
World rejects any typed subscription registry until protected typed
membership and revisioned delivery are independently qualified.

## Unmounted durable group admission slice

One exact DynamoDB transaction can read the current sealed actor's binding,
a versioned group definition, and that account/world/channel-kind's member
row. The membership key is per account; no scan, secondary index or global
membership counter is used for admission. A row must have current definition
and binding versions, explicit presence and subscribe permission, and the
exact account and character. Guild, Alliance, Party and Raid use the same
check but distinct typed keys. This is only fresh admission. No mounted
provider, game writer enrollment, active subscription revocation, fanout,
history, recovery, or managed AWS approval follows from this evidence.

The narrow removal owner only removes an exact member: it checks a separately
provisioned immutable writer epoch, the current active definition and both
expected member and actor versions in a single transaction. Competing removal
commands cannot both advance the revision. An unconfirmed result does not
authorize a retry or a successful response. This does not authorize a
timed game-writer credential or release active WebSocket revocation.

The owned transport fixture opts an exact typed group into a short local
lease. Without an explicit TLS fixture it uses the in-process broker. It checks the current member before
subscription and fences native queue dequeue after a trusted local removal
notice. An actual old WSS socket retains unrelated World admission. This
does not provide renewal, distributed notification, an egress contract at
DynamoDB commit time, or production group publication.

An optional owned recheck observes a definite current denial from the exact
DynamoDB authority and closes the same local gate without a manual notice.
One bounded loop is tied to adapter shutdown; provider failures never renew
the short lease, and a response for an older actor generation cannot close
a newer registration. This fixture still makes no cross-node or commit-time
guarantee.

When the exact pinned TLS Valkey fixture is supplied, two separate
protected adapters share the broker but not their session registry or
member-proof state. One DynamoDB removal is observed independently;
each original socket rejects the next broker frame at native dequeue
and can still subscribe to World. Only the post-observation, owned
two-node case is verified. This is not managed or distributed
commit-time revocation.

Placement is a separate programmatic owner, bound to a provisioned writer
epoch and a current independent game-roster entitlement. One conditional
transaction checks the active definition, actor binding and roster version,
sets the exact member, and advances an account/route entitlement watermark.
Replaying the same or an older roster cannot restore a removed member. Only
a separately authorized newer game roster can do so. This is not a timed
game credential, a public write endpoint, or a moderation override.

Definition rollover invalidates admission under the old definition. An exact
member compare-and-swap may move a row forward to a current definition only
with a newer independent roster revision. Neither the membership revision
nor the applied roster watermark resets at rollover.


An explicitly assembled owned adapter may serve a World audience and one
exact typed group in the same tenant and world using its one TLS broker.
Both routes must retain their separate queue checks and share only the
current sealed session. A group-only denial cannot deny matching World
publications. This option is not mounted in the executable or available
as a client group-writer feature.

A coherent signed membership observation also returns the exact definition
and member revisions. An owned adapter requires that pair when dequeuing.
A later positive with different versions closes the old grant just like a
definite denial; a remove-and-rejoin between rechecks cannot make the older
subscription fresh under the newer grant. This conservative fixture does
not rebind its fenced account, renew a proof, or implement production rejoin.

An explicitly selected owned renewal mode may extend only the still-current
membership observation with the exact same revisions. It is bounded by
each socket's immutable session horizon and independent session freshness.
An unavailable or late response cannot renew after expiry, and fresh
admission begins a new local stamp if the old watch expired. An old
subscription cannot borrow it. The conservative permission-change fence
is not reopened. This mode does not qualify group production or polling
capacity.

A proven owned group programmatic publish is explicitly ephemeral. It
requires a separate current send grant tied to the exact definition,
membership and protected actor versions, not the subscribe flag. It uses
the same one-route broker adapter and v2 player envelope with the signed
server account. There is no client publish, public HTTP ingress, replay
or durable delivery guarantee in this test profile. A provider failure
or late outcome does not confer a receipt or automatic retry.

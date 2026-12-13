# ADR-0023: Timed event channels with authoritative cutoff

- Status: Proposed.
- Baseline: `e08edbd0b39edfcbf72477d00493526e54c4b36a56da1d322e5359997a05f4c4`.
- Owners: [#420 design review](https://github.com/lqepoch/nexvox/issues/420#issuecomment-7674395773), #381, #383, #385 and #5.

## Product scope and architectural decision

A trusted game service schedules a world-local event, assigns eligible game
participants, and can archive the event. An eligible player opens the discovered
channel on an existing native WebSocket. Once the event ends, old and new
subscriptions cannot receive new event payloads. Other subscriptions on the
same connection continue. This increment is ephemeral; it does not promise
a durable event log, cross-world authority, or deployed GameLift support.

Reuse Channel Engine identity and lifecycle, the existing independent game
roster and protected membership checks, and native Centrifuge publication and
subscription. Keep persisted kinds 1–9 and existing topics unchanged. An event's
opaque, immutable ID is distinct from its display label, and an archived ID
cannot be reused. The exact active interval is start inclusive, end exclusive.
The caller cannot supply the clock that decides access. Store the deadline with
the same authority as the definition and recheck it on discovery, admission,
send and outbound visibility. DynamoDB TTL may eventually remove disposable
projection rows if enabled on the table; it provides no authority and does not
remove tombstones. The scoped retry key derives an immutable occurrence ID,
never permission or a reusable display-name alias.

The current formal test delivery proof has one group slot per connection and
one owned route. Change proof ownership to a bounded collection keyed by exact
connection and typed topic. Share a bounded refresh and expiry loop instead of
creating a refresher per channel. Do not let failed or over-budget refresh extend
any proof. Old arcs keep their wire behavior; rejected subscriptions do not
consume a permanent slot. Native write-side checks prevent a queued event from
using an expired proof. Each admitted proof also retains a non-extending local
monotonic deadline and permanent stamp retirement on observed expiration, so
a wall-clock correction cannot revive that already-issued subscription. This
is an authorization boundary, not a promise about the time of arrival of a
frame already written or cross-host clock synchronization.

## Separate workload and player authority

A player token never creates a channel or assigns membership. Verify a
dedicated machine principal and use the configured world/action authority, not
tenant, caller IDs, or role fields from the request. The separately configured Cognito machine-token flow was proved on signed
AWS Emulator 1.0.1218. Reuse the pinned JWKS verification and check the exact
machine app-client identity, subject and scope before checking transactional
control grants. There is no player-token fallback. Preserve separate management
and player admission, consistent definition/membership versions, exact replay
and cleanup that cannot restore removed access. Each trusted game roster
revision updates the existing canonical membership and independently granted
send state, plus a disposable per-player candidate in the same transaction.
Do not create a second chat roster or infer send authority from subscription.

## Bounds, compatibility and rollout

Use a capped half-open event window and explicitly bounded per-connection live
subscriptions, discovery candidates and refresh work. The first owned formal
profile caps proof slots at eight per connection and tracks at most sixteen
active or quarantined event grants per process. Discovery uses a strongly read,
per-player partition sorted by end time, examining sixteen candidates and
returning a bounded window of up to six exact active definitions, never a
complete or durable catalog. Supplying an event ID still requires current
authorization. These limits are not capacity claims. Version definition reads
together with lifecycle changes; a save or archive is conditional on the exact
previous revision. A short acceptance deadline does not establish physical
commit time: retain the existing admission/transaction authority split and
enforce cutoff independently at egress. Preserve existing identifiers and stored
group contracts; no reserved world alias. Hide the explicit profile on rollback
while keeping definitions and tombstones. Keep cross-world work separate until
its authority and route version are designed.

## Evidence required before publishing

Use a verified game-service caller, three distinct player scenarios, signed
owned AWS Emulator and actual Centrifuge WebSockets with real local Valkey.
Exercise repeat create, version conflicts, membership isolation and concurrent
subscriptions. Retain the DB row and an existing subscription across cutoff;
show that discovery and send/readiness no longer expose the event and that
its queued/new payloads are not written while an unrelated allowed channel on
the same connection still works. Recreating the display label must not carry
forward new or old membership. Run prior group regressions and measure declared
bounds. Emulator evidence is not production- or engine-level qualification.

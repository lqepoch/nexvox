# Active membership revocation across realtime owners

**Proposed; not mounted.** The versioned membership service tests authority-checked deltas, and the loopback test proves that a fresh subscribe checks membership. Neither proves revocation of an open subscription. [ADR-0017](ADR-0017-session-revocation.md) owns account-wide session revocation and remains independent.

## Authority and event ordering

- Check the exact tenant/account session generation and expiry independently of membership. Bind membership to tenant/world/channel and canonical player. Removing a member must not advance the session generation or deny unrelated channels.
- Commit an authority-checked, expected-revision delta, per-player state and change intent atomically. Use the channel revision to serialize writes and stamp each affected player's retained record (including removal tombstones). Changing another player never invalidates this player's stamp. Remove → re-add advances the stamp and never renews an old subscription. Restore must prove no rollback or introduce a new fenced authority incarnation.
- A bounded tenant-qualified change hint is only a wakeup; it never substitutes for a current authority read. Duplicate, lost or reordered hints and broker outages must not prevent bounded, fair periodic reconciliation of owned subscriptions against authority. Retain local protection leases with explicit expiration when a fresh read cannot be obtained. Report actual commit, local observation and terminal cleanup separately.

## Owner gate and bounded cleanup

1. Admit each new subscribe/recover only after both current session and scoped membership checks. Reserve finite registry capacity. Track the exact subject/player binding, route, membership stamp, node boot ID, connection incarnation and subscription incarnation. Finalize registration under the local fence; an in-flight older read cannot overwrite an already observed newer state.
2. Serialize local observation with protected enqueue and dequeue for that exact subscription. On observing removal or newer membership incarnation, close the gate first. Missed removal followed by re-add still invalidates the old stamp when reconciliation observes the new one. Notifications never lower the seen fence or reopen a gate. The independent session gate can close all registrations for a revoked account.
3. Request local unsubscribe after the fence, outside the registry lock. Keep bounded, deduplicated, incarnation-specific pending work, with bounded concurrency, time, retries and total charges. Genuine transport cleanup supplies a terminal receipt; timeout remains pending. Do not invoke broker-first global unsubscribe/disconnect or mistake request acknowledgment for removal. If the transport cannot target the precise incarnation or enforce a local gate, leave the feature unavailable; any explicitly reviewed whole-connection fallback has collateral and is not scoped proof.
4. Bound registry, queued bytes, hint ingestion, reconciliation batch/cycle, authority reads and cleanup. At lease expiry or saturation that prevents checking authority, close affected gates and raise health/pending evidence instead of admitting from stale state. Process restart must revalidate before serving.

**Claim boundary:** no stale fresh admission whose authoritative read is ordered after commit; no new protected enqueue or dequeue after that owner applies its local fence, only once those hooks exist and are tested. A commit is not an instant global wire cutoff. Another owner may not yet observe it. Already queued, selected, writing, TCP-buffered or received frames cannot be recalled. Bound and tally these separately; discard application-owned pending work where the transport supports it.

## Test matrix before deployment

| Interleaving | Required observation |
| --- | --- |
| Real JSON and Protobuf sockets on two independent localhost owners; remove one membership | New/recovery requests denied; separate local fence and terminal receipts at both owners; zero new affected enqueue/dequeue after each observed fence; same-name second tenant and unrelated channel still receive real traffic. |
| Commit before publication, then notification lost/reordered or broker unavailable | Durable authority remains correct; fair, bounded local reconciliation detects newer stamp. Lost acknowledgment and same-expected retry do not re-add membership. |
| Remove → re-add; delayed unsubscribe vs new subscription | Existing old stamp remains fenced. Only independently authorized fresh subscription becomes eligible; delayed cleanup cannot target a new connection/subscription incarnation. |
| Stale/unavailable authority, restart, capacity ceiling, hung cleanup | Lease expiry fences; no authority rollback, excess allocations or false completed receipts. Owner unknown remains unknown. |
| Protected traffic already pending when a writer stalls across the fence | Distinguish discarded application buffers, pre-fence work already handed to transport, and any new enqueue/dequeue. Record commit-to-owner-fence and fence-to-terminal-cleanup p50/p95/p99/max, counts and configured bounds separately. |

## Pinned transport boundary and recommended fallback

NexVox pins Centrifuge v0.40.1, upstream commit 79c893e8692d5caf29e4c1e5983191e6e5ee3530 (from the reviewed Go module's Origin metadata).

- Fresh subscription authorization is supported, but the stock hub [fans out directly to the client's publication path](https://github.com/centrifugal/centrifuge/blob/79c893e8692d5caf29e4c1e5983191e6e5ee3530/hub.go#L1418-L1420), which [buffers or enqueues outgoing items without our authority callback](https://github.com/centrifugal/centrifuge/blob/79c893e8692d5caf29e4c1e5983191e6e5ee3530/client.go#L773-L797). SubscriptionReady signals [completion of that subscribe callback](https://github.com/centrifugal/centrifuge/blob/79c893e8692d5caf29e4c1e5983191e6e5ee3530/client.go#L2988-L2993), not future publication admission.
- The public adapter still performs fresh admission and does not enable retained recovery. The pinned [subscribe hook construction](https://github.com/centrifugal/centrifuge/blob/79c893e8692d5caf29e4c1e5983191e6e5ee3530/client.go#L2979-L2986) exposes `Recoverable` as a capability, not proof that the client requested a resume. Keep typed recovery policy separate until the boundary can authenticate actual recovery intent. The [direct Guild policy regression](../../internal/service/authorization/admission_test.go) verifies current membership and Subscribe authorization without enabling protocol recovery.
- The supported [OnTransportWrite event](https://github.com/centrifugal/centrifuge/blob/79c893e8692d5caf29e4c1e5983191e6e5ee3530/events.go#L620-L639) can veto an item already dequeued, before single or batch transport writes. [Writer sequencing](https://github.com/centrifugal/centrifuge/blob/79c893e8692d5caf29e4c1e5983191e6e5ee3530/client.go#L4356-L4452) checks items before the actual write lock; an accepted item can be in flight at fence time. The event has no subscription incarnation, and the publication enqueue sets its channel field only when the metrics namespace callback is configured. A topic label, if present, still cannot tell an old queued item from a new subscription on that topic. This is post-dequeue suppression only, not enqueue prevention, selective strict parity, a transport-terminal receipt, or a boundary for interpreting recovery responses. Do not parse or intercept raw encoded frames to manufacture a fence.
- [Client.Unsubscribe](https://github.com/centrifugal/centrifuge/blob/79c893e8692d5caf29e4c1e5983191e6e5ee3530/client.go#L1685-L1717) is topic-only and has no caller context or exact subscription-incarnation match. [Client.Disconnect](https://github.com/centrifugal/centrifuge/blob/79c893e8692d5caf29e4c1e5983191e6e5ee3530/client.go#L1746-L1766) targets the connection object but starts asynchronous cleanup. [Node.Disconnect](https://github.com/centrifugal/centrifuge/blob/79c893e8692d5caf29e4c1e5983191e6e5ee3530/node.go#L1487-L1515) sends broker control before local action. If a legacy fallback is justified, irreversibly fence the entire owned connection incarnation, request exact local disconnect once within bounded admission, hold capacity until actual cleanup, and do not permit a later re-add to reopen it. This interrupts unrelated subscriptions on that connection; it is not scoped revocation, does not prevent stock enqueue before teardown, and cannot retract items previously passed to transport.

Prefer authoritative REST/gRPC pull for protected content, with optional non-sensitive coalesced hints that carry no protected payload, participant, or cursor information. Missed hints degrade latency only; consumers must independently poll under current authority, and a hint is never a grant. If full protected push is necessary, require application-owned bounded delivery with exact incarnation stamps at enqueue and dequeue, and test the actual transport handoff. Client.Send alone does not eliminate the upstream queue. The local session owner remains account-scoped, not a substitute per-channel gate. Until the selected handoff is proven, defer protected push rather than proposing a test that manually closes a socket and calls that enforcement.

## Owned native World recovery boundary

For an explicitly composed local World route, the protected adapter may
qualify upstream Centrifuge recovery against bounded Valkey history. This
does not add a wire-facing token endpoint, enable recovery for groups or
other protected routes, or change any normal executable defaults.

The local adapter grants a recovery floor only after fresh authorization
for the exact sealed issued session and a body-free observation of the
broker's current epoch and offset. The opaque handle is stored by digest
in a bounded process-local registry for at most fifteen seconds and never
survives restart. It is bound to the precise topic and uninterrupted local
audience witness, not just the database revision. Reacquiring even the same
revision after an authority gap does not reauthorize an older handle.
The requested offset cannot precede the server floor; a mismatched epoch,
unavailable authority, or unverifiable continuity requires ordinary
authorized re-synchronization, not a wider replay.

The trusted pre-command hook sees the actual resume options before the
broker handles them. The same connection may not replace its accepted
recovery witness. Native replay results are gated again using only trusted
queue metadata (subscription frame and exact channel), a live session
registration and the still-current witness. No raw encoded frame is parsed
for authorization and no server subscription is recovered during CONNECT.
Once bytes have passed the dequeue check, this contract cannot recall them.
Both native encodings, older offsets, alternate sessions, changed viewer
revisions and the default disabled profile require direct socket evidence.

The World fallback snapshot may use a separate, bounded
`PROTECTED-HISTORY` pointer index. For audience-fenced acceptance only,
the pointer is committed with the existing message, receipt and due intent.
It uses the shared history planner's exact UTC bounds and deterministic
sharding, with its own schema and audience revision in both key and item.
Its body adapter checks the protected audience-bound record at the exact
message key; the ordinary reader cannot hydrate this namespace. It does
not read due markers as history because confirmation retires those markers.
This is storage, not visibility authorization, historical coverage, or
a public snapshot endpoint. Composition must independently recheck the
sealed caller, historical eligibility, coverage window and viewer revision
before releasing data, and must not infer coverage from old unindexed rows.

The owned snapshot composition samples the native broker floor before its
independently authorized, coherent durable page. It does not apply state
inside the SDK's GetState callback. An eligible client stages that state
for the exact attempt, applies it only on the matching successful
subscription, and deduplicates any live/recovered publication already in
the snapshot by immutable message ID. Incomplete pages fail closed until
a qualified, bounded multi-page contract exists. A fresh subscription
attempt after a gap needs a credential bound to the new floor and scope;
the pinned Go client's automatic retry of error 112 does not, by itself,
guarantee replacement of a cached subscription token.

The owned broker-loss control keeps the protected adapter, signed DynamoDB
authority, and client WebSocket while replacing one volatile TLS Valkey
process at its literal loopback endpoint. A new stream epoch is not seamless
delivery on the old subscription: the expected native insufficient-state
event revokes that subscription, and the same authorized socket must
explicitly subscribe again. An older recovery floor cannot release
replacement-epoch history. This fault test does not model replica election,
cross-host DNS, IAM reauthentication, or a production downtime SLO.

The signed-emulator binary can opt into an owned snapshot writer explicitly
(`owned-snapshot-writer-v1`). Only this IPv4 loopback profile mounts
`POST /v1/chat/world/recovery/bootstrap`. The request takes a protected
application session, no query, body or idempotency key. A Cognito access
token alone cannot call this endpoint. The same current viewer revision
must pass an independent World history grant; the response is private and
not cacheable. An explicitly supplied UTC coverage start must belong to the
owned fixture; it is not evidence of migration coverage. The result is one
complete bounded page with its native epoch/offset and opaque subscription
ticket, not an unbounded export or a guarantee that previously disclosed
bytes can be revoked. Stock due, leased, receive-only, and managed gateway
profiles do not mount this route.

The owned snapshot writer may explicitly select
`snapshot_position_sync: "owned-native-v1"`. The existing adapter then uses
Centrifuge's channel medium only for canonical audience topics for that
exact typed World route; every audience revision has a separate medium.
The shorter protocol maintenance cadence makes the position probe observable
within the owned 30-second session. It is not a new authority check, and it
does not change the application's lease, history grant, delivery fences,
broker profile, managed gateway, or the default writer. An unavailable
broker can defer a probe. A confirmed position gap invalidates the
subscription; it does not backfill data or heal the gap on the node.
Process-wide `UseSingleFlight` remains off.

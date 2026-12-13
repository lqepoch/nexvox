# ADR-0022: Private conversation inbox with current viewer authority

- Status: Proposed on reviewed main f5b4e91024910196c4f5d913019f48b8612a3b35c94cfc20e8ee077547c44ed7.
- Review: https://github.com/lqepoch/nexvox/issues/419#issuecomment-7673986168
- Candidate owners: #419, #203, #382, #383; preserve private acceptance ADR-0020.

## Consumer and exact outcome

A returning player can sign in, open a private inbox and discover recently
updated authorized conversations without already knowing a peer alias. Each row
can open existing authorized durable history, with an honest unread flag tied to
the same self marker on multiple devices. This is not live fan-out, exact unread
counts, a gameplay roster, or a second chat engine. Use a formal product route
and real clients with signed owned AWS Emulator; no production activation.

## Existing boundaries and alternatives

The existing private writer creates two immutable history pointers and advances
the pair's accepted ordinal in one conditional acceptance transaction. The
private directory establishes canonical accounts/incarnations, not permission to
reveal them. Per-viewer history grants and bilateral block epochs fence release
separately. The self marker already binds viewer incarnation, locator and both
block revisions. PrivateTest currently mounts internal fixtures: reuse the
established V2 provider/session components, not its test URL or synthetic data.

Prefer one compact base inbox pointer per pair viewer, written by the existing
two-party acceptance transaction. A keys-only recent-activity index can find
bounded candidates but never authorize or hydrate body/metadata. Key partitions
by opaque tenant/viewer/incarnation and sort by canonical activity time plus
locator; stable base keys do not create edges every time a block changes. Last
incoming retains its own visibility epochs and is not rebased by the viewer's
outgoing writes. Acceptance time orders a presentation, not physical commit
time. Keep independent required fences even when indexes lag.

Reject scanning all pair rows or indexing every immutable message pointer:
amplification grows with history and old rows survive visibility changes.
A strong base table with a moving primary sort key requires guarded removal of
each old ordered row plus exact prior ordering for both participants, increasing
transactions and contention; revisit only if measured GSI lag is unacceptable.
No second outbox/write pipeline, no inferred alias for a recipient and no
permissions deduced from broker presence.

## Authority and wire / data bounds

Recheck current sealed session, exact viewer/incarnation, opaque locator and
peer/incarnation, current independent history grant and bilateral block
revisions before releasing a candidate. Return body using existing private
history authority, never from an index. A conversation-reference read must be
treated as exact locator lookup, not substitute raw user identifiers or grant
broader alias-based send. Reuse existing viewport/marker semantics; do not
invent a public reverse of the private peer account map. The exact locator
history endpoint returns the current contiguous visibility prefix and stops at
a verified earlier block epoch; it never returns the old epoch or searches
past an unverified pointer. The legacy alias-based route is unchanged.

An unread flag compares latest incoming ordinal in the current exact visibility
epoch against the current viewer's self marker. Pair ordinal minus marker is
wrong (counts self sends and hidden epochs); exact counts require an explicit
incoming-order contract. Mark uncertain or unverified unread separately from
read. No new per-recipient fan-out for public World traffic.

Bound query candidates separately from visible rows, start with a small page
(6 visible from 16 candidates) and limited source work. Measure transaction
actions/size, conditional hot keys, base and index amplification, concurrency
and latency before widening. An encrypted continuation constrained to the exact
viewer/incarnation and short expiry is important: a raw after-key from denied
candidates could leak their activity timestamp or pair locator. Reuse the
repository's authenticated envelope pattern with distinct purpose/key and
explicit rotation; stateless cursors are not credentials. No atomic snapshot
claim for mutable index ordering. Clients deduplicate by opaque reference and
refresh for updates after the issued boundary.

## Migration and rollback

Version the inbox pointer and provision the index as a separately audited
capability. Preserve established acceptance, retries and direct private
history during deployment. Existing accepted messages are not automatically
indexed by adding a GSI: establish a documented coverage boundary or bounded,
resumable, verified migration rather than scanning all messages in an HTTP
request or claiming full legacy coverage. Only advertise full inbox after
consistent writer versions and verified coverage. On rollback withdraw the
capability before reverting writers, retain accepted records and markers,
never purge rows to hide stale output. Access control continues to fail closed
even if the index is stale, unavailable or too costly.

## Acceptance

Use two independently authenticated clients plus a second device against the
formal API and owned emulator. Send while the peer is offline; on sign-in
list at least two visible private conversations, open the exact authorized
history, advance its existing marker and observe the flag on the second device.
Test stable ties/cursors, own sends, concurrent acceptance, bilateral blocks
including unblock, changed incarnation, stale GSI, ordinary provider failures
and duplicate requests. Record actual transaction and read amplification,
bounded latency and throughput evidence. Keep managed cloud, engine and public
PRO parity separately unverified.

References: existing #419 / #203 / #382 acceptance, ADR-0020, public Vivox
conversation/history docs, and the official DynamoDB GSI and transaction APIs.

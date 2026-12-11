# Private acceptance authority fence (proposed extension to ADR-0018)

This draft applies only to private send acceptance and exact retry. It does not add a route, change REST/gRPC or SDK contracts, or select a production storage engine. The current private-policy coordinator's independent directory, general-policy and moderation reads remain point-in-time checks; wrapping them in a single function cannot produce an atomic fence.

## Authority ownership and snapshot

One transactional authority namespace owns every fact that may revoke acceptance. Use tenant-qualified exact keys with canonical typed components, never a secondary index, scan, or a cache as authority. Keep a nonzero monotonically advancing revision per item. Missing, duplicate, mismatched, or unknown facts fail closed. Do not reset a revision on deletion, restore, unblock, or alias reuse: retain a tombstone or add an immutable incarnation. A restore with unknown incarnation history fences the entire namespace until verified.

| Record | Exact key dimensions after tenant | Checked state |
| --- | --- | --- |
| Directory binding | Actor subject; requested peer reference (separate items) | Active canonical accounts, immutable account incarnation, peer-reference mapping revision. Tombstone/mapping changes invalidate grants. |
| Session | Verified actor and session identifier | Active generation and expiry. Never trust TTL deletion as a policy transition. |
| Directional general policy | Canonical actor, canonical peer, operation | Explicit send allow and current relationship revision. This record must be authoritative for all independently changing grant inputs; if not, check their source items too or disable. |
| Moderation edges | Actor → peer; peer → actor | Explicit initialized state and revision per direction. Either block denies. Only the recipient's inbound mute for this actor denies this send. An absent row is not proof of no block. |
| Conversation pair map | Canonical unordered pair | Immutable mapping to an opaque locator. Creation and uniqueness of the separate reverse lookup are fenced in the acceptance transaction, not allocated by policy evaluation. |

Read the actor, peer reference, session and dependent policy records as one coherent read set. For dependent keys, a first directory lookup may discover the canonical peer, but that result is not authority. The final snapshot must reread those lookup items together with the exact derived records and reject any change of canonical target or incarnation. Bound the set size and reject unknown requirements. Convert the snapshot to an internal grant whose binding contains the action, directed pair, session and expected item revisions, not just a timestamp or one unrelated counter. A grant is not exposed to clients and never reused across attempts. Separate providers must not appear authoritative until a transactional coordination design is proved; eventually consistent mirrors cannot provide immediate revocation semantics.

## Acceptance and exact retry

Serialize these logical operations in one transaction, with conditions collapsed into the mutation on an item whenever both target the same key:

1. Check the still-current authority vector, presence and affirmative state, including trusted time-based validity at the write linearization point.
2. If required, conditionally create the canonical pair and reverse locator mapping together; if another writer wins either uniqueness check, discard the candidate locator and perform bounded reevaluation.
3. For new acceptance insert the directional retry item (tenant, actor, counterpart, retry key), immutable recipient-scoped message, and dispatch intent. Bind the receipt to the exact body digest and resolved immutable identities. No writes survive a failed condition.
4. For replay, check all same authority conditions in the same transaction as verifying the existing retry item's exact scope/content and immutable receipt. Return the receipt from that fenced result, never from an earlier discovery read. Different content is a conflict only after current authority is validated. Unknown write outcome returns unconfirmed; later authorized exact retry resolves it without a second message or intent.

A database transaction that compares a timestamp supplied by application code does not, by itself, prove expiry at the transaction's linearization point. SDK timeouts also do not prove that a transaction failed to commit. For expirations that reduce permission (such as session or grant expiry), require a trusted commit-time predicate or a reviewed serialization design establishing an equivalent guarantee; if the chosen engine cannot prove that, leave private durable acceptance disabled. For expirations that only restore permission (such as inbound mute ending), an authoritative versioned unmute can run late without early release; report the delay, and do not allow based solely on stale cache or TTL cleanup. No new infrastructure/IAM is implied.

## Proof before activation

| Deterministic interleaving | Required observation |
| --- | --- |
| Peer alias remaps or account is re-created after discovery, before the coherent read | Reject the stale derived keys; do not reroute an older grant to the new peer. |
| Block, relevant mute, session revoke, relationship deny, or peer remap linearizes before acceptance | No message, retry record, locator, or intent commits under the previous grant. Test each record separately and exercise both block directions. |
| Policy changes allow → deny → allow before old acceptance resumes | Old revision fails despite allow being restored. A fresh request may be evaluated. Verify unrelated tenant unaffected. |
| Acceptance commits before a revocation | One prior accepted receipt exists; subsequent revoked exact retries disclose neither its existence nor its content. Pending dispatch follows ADR-0018's separate fresh gate. |
| Exact concurrent retries, with one lost acknowledgment, no revocation | At most one message/intent and one stable receipt; a different body only conflicts after a current authorized fence. |
| Two authorized transactions create the same canonical pair; one opaque locator also collides with another pair | One forward/reverse winner; no remapped locator, partial allocation or duplicate message. |
| Time-sensitive permission expires while a commit attempt is stalled, or an authority item disappears mid-attempt | No newly authorized result after expiry at the asserted authority boundary; fail closed on missing or unproven authority. |

First acceptance evidence should be a deterministic local transaction model or a separately authorized provider transaction test with a written semantics review. The existing memory fixture suits one-lock ordering evidence, not storage time semantics or cross-provider authority. No production route, production authority claim, locators exposed to clients, or deployment until review and evidence establish the chosen store's actual guarantees.

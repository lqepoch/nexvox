# Private message acceptance boundary

This is an internal write-side contract, not a private messaging endpoint. A trusted caller derives the exact actor and counterpart; membership in their canonical pair only checks structural scope. Every attempt, including a duplicate, must obtain new send-specific authorization. The versioned, length-framed SHA-256 domains isolate private retry keys and exact content from world sends. The retry scope includes tenant, sender, counterpart and retry ID; reversing sender direction changes it. Text is bounded, UTF-8, and otherwise kept byte-exact.

The existing private-policy coordinator remains a point-in-time observation, not a transaction fence. The existing in-memory owner keeps its strict lease semantics. Neither produces a durable grant.

## Owned emulator proof

The V2 DynamoDB experiment follows [ADR-0020](../../../docs/adr/ADR-0020-private-acceptance-linearization.md), option 2. A versioned Cognito issuer creates the opaque session and its exact subject-directory anchor together. The send transaction fences that anchor, the current sender session/binding, canonical account incarnations, the recipient's exact untimed account and alias, directional policy bound to both account incarnations (legacy V1 grants are rejected), both initialized block records, and the operator's writer epoch. A first acceptance also creates one forward/reverse opaque conversation locator. Pending intents and directional receipts do not contain message bodies; a separate immutable row owns the recipient-scoped body.

The signed owned Emulator test exercises atomic issuance and acceptance, retry without a duplicate, conflicting content, withholding a late response, directory/alias and revocation races, block on either side, stale writer epochs, and conversation incarnation reuse denial. A timeout does not prove that a durable submission rolled back. A freshly authorized, exact retry may resolve that ambiguity. Neither a receipt nor an intent is a WebSocket delivery or history-read grant.

The separate, unmounted history reader uses commit-ordered participant pointers. It verifies current account and alias incarnations, an independent history grant, and both block revisions before locating a body and again in the coherent body-read transaction. An older pointer does not regain eligibility after a block is removed. The signed emulator test writes while the recipient has no issued session, then uses a fresh recipient login to read the exact body from DynamoDB without a broker notification.

The internal recent window accepts between one and eight positions, newest first. It verifies the complete window with one final transaction (at most 28 exact reads) and admits no partial result if authorization, pointer integrity, or the visibility epoch changed. It is not pagination or an unread count. A window crossing an old block epoch fails closed rather than omitting older entries; a smaller current-epoch window may still succeed.

The signed integration fixture explicitly mounts the same protected HTTPS host on literal IPv4 loopback with an isolated anchored private audience. It uses two PKCE users in one owned pool and a fixed pair with independently pinned account lifecycles and peer references, independently authorizes read and write, and verifies that a World session cannot call the private path. The formal local `protected-emulator` command only mounts these paths through its explicit fixed-pair test configuration. No executable serving profile grants production writer authority or enables public private history or dispatch. Before activation, an operator must explicitly own the versioned directory and writer rows, fence old writers and unqualified restores, confirm retention/restore and IAM, and prove limits against the intended deployed topology. Separate recipient dispatch and history authorization remain independent.


An internal authoritative selector can select more than one configured peer
for the same anchored private caller. It verifies the caller's existing
private session, binding, and directory anchor before using the typed alias
as a candidate. The send and history owners independently recheck the exact
selected alias revision and account lifecycles and keep their existing
directional grants and bilateral blocks. A change after discovery denies
this attempt rather than consulting a different target. The selector is
not a conversation-list API; the executable only exposes it through the
explicit owned directory test profile. Before
an external contract, separately define what a user-visible alias remap
means for a brand-new retry submitted after the remap: current retry
identity is canonical-participant-scoped, not alias-scoped.

The internal self marker is an explicit acknowledgment of one exact
currently readable message. It advances monotonically per canonical
viewer, account incarnation, conversation, and bilateral visibility
epoch. It rechecks the current history grant and exact stored witness in
the write transaction. Its state is not peer-visible, not a delivery
receipt, not an unread estimate, and not mounted by the command. A late
provider outcome is not reported as success and is not retried automatically.

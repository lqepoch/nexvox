# Private message acceptance boundary

This is an internal write-side contract, not a private messaging endpoint. A trusted caller derives the exact actor and counterpart; membership in their canonical pair only checks structural scope. Every attempt, including a duplicate, must obtain new send-specific authorization. The versioned, length-framed SHA-256 domains isolate private retry keys and exact content from world sends. The retry scope includes tenant, sender, counterpart and retry ID; reversing sender direction changes it. Text is bounded, UTF-8, and otherwise kept byte-exact.

The existing private-policy coordinator remains a point-in-time observation, not a transaction fence. The existing in-memory owner keeps its strict lease semantics. Neither produces a durable grant.

## Owned emulator proof (not mounted)

The V2 DynamoDB experiment follows [ADR-0020](../../../docs/adr/ADR-0020-private-acceptance-linearization.md), option 2. A versioned Cognito issuer creates the opaque session and its exact subject-directory anchor together. The send transaction fences that anchor, the current sender session/binding, canonical account incarnations, the recipient's exact untimed account and alias, directional policy, both initialized block records, and the operator's writer epoch. A first acceptance also creates one forward/reverse opaque conversation locator. Pending intents and directional receipts do not contain message bodies; a separate immutable row owns the recipient-scoped body.

The signed owned Emulator test exercises atomic issuance and acceptance, retry without a duplicate, conflicting content, withholding a late response, directory/alias and revocation races, block on either side, stale writer epochs, and conversation incarnation reuse denial. A timeout does not prove that a durable submission rolled back. A freshly authorized, exact retry may resolve that ambiguity. Neither a receipt nor an intent is a WebSocket delivery or history-read grant.

The separate, unmounted history reader uses commit-ordered participant pointers. It verifies current account and alias incarnations, an independent history grant, and both block revisions before locating a body and again in the coherent body-read transaction. An older pointer does not regain eligibility after a block is removed. The signed emulator test writes while the recipient has no issued session, then uses a fresh recipient login to read the exact body from DynamoDB without a broker notification.

No serving profile currently mounts either adapter, grants production writer authority, or enables public private history or dispatch. Before activation, an operator must explicitly own the versioned directory and writer rows, fence old writers and unqualified restores, confirm retention/restore and IAM, and prove limits against the intended deployed topology. Separate recipient dispatch and history authorization remain independent.

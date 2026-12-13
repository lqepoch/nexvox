# ADR-0025: Typed replies with independently authorized World context

Status: implementation for an opt-in owned World profile. It does not authorize production deployment or complete [#421](https://github.com/lqepoch/nexvox/issues/421). [Pre-code decision](https://github.com/lqepoch/nexvox/issues/421#issuecomment-7675453620) on main `79f51f9`; owners [#203](https://github.com/lqepoch/nexvox/issues/203), [#382](https://github.com/lqepoch/nexvox/issues/382), [#383](https://github.com/lqepoch/nexvox/issues/383), [#386](https://github.com/lqepoch/nexvox/issues/386).

## Consumer and decision

A player can use the current protected World send API to reply to a visible message. A second player can receive the reply in native Centrifuge, recover it at a valid stream position, and open the original when still authorized. The WebSocket frame and staged bootstrap snapshot carry only the new message and the optional `reply: true` marker. They never carry the target ID, target body or target author. Clients use the new message's own ID to request exactly one separately authorized original. Legacy clients can keep showing the reply as ordinary chat.

Keep one immutable target field on the canonical protected message. Reuse the existing acceptance, receipt, outbox, history pointer, authority rows, and native broker. Do not embed a durable quote, send original metadata to all live subscribers, add per-recipient reads on publish, or create a second history store. An ephemeral event does not own an immutable original, and the private dispatch owner is not yet eligible under ADR-0020; neither gets this feature by implication. The v1 protected World rows in scope are immutable, with no formal editing API. A future mutating state/schema must preserve both fences and refuse old incompatible readers/writers before activation.

## Exact authority, idempotency and limits

| Boundary | Authority and upper bound |
| --- | --- |
| Ordinary World send | Same auth, JSON body, provider request and frame. No reply field unless the owned profile opts in. |
| Reply admission | Exact protected session and existing send/audience grants; two additional projected entries in the existing DynamoDB transaction read (independent history grant and exact original). Same tenant/world/channel/audience and within the configured coverage and rolling last hour; original cannot be accepted after the new reply timestamp. |
| Acceptance and replay | Two additional conditions in the existing write transaction pin history grant revision, enabled state and immutable target scope/timestamp. The canonical row contains only the reference; the receipt contains a kind bit, not the target. Reply identity includes the original ID. Identical authorized retries resolve the same receipt; a different authorized target conflicts. Reconcile checks all current authority and target metadata before releasing a receipt. Ambiguous writes are not resubmitted automatically. |
| Reply context | Protected, no-store POST accepts only the visible reply ID, 256 request bytes, four global concurrent lookups, two seconds. A consistent metadata-only discovery selects the original. One six-item coherent read checks exact session, binding, live audience, history grant, reply row, and original row before returning one DTO. Both must still be inside the authorized time window; missing, foreign, retired or denied context is concealed. No scans, broad listings or newly required IAM actions. |
| Publication | One existing broker operation. Plain application payload is byte-identical; reply counts its boolean marker in the 16 KiB envelope budget. The claim checks the immutable reply field, and snapshot and native recovery reuse the same authorization. |

This is a route-level World history grant plus an exact per-session/per-account binding, not a generalized account-specific ACL. An authorizing read is ordered at its coherent DynamoDB snapshot and response is suppressed under a late operation/session deadline. A subsequent authority change may happen after an already-authorized read; bytes already sent cannot be recalled. The HTTP acknowledgment still means accepted, not broker confirmation, client receipt or read.

## Activation, rollback and acceptance

Only the signed loopback `owned-snapshot-writer-v1` profile can enable `world_reply_enabled`; it is off by default. Existing profile excludes private/event/group mixing. Disable new rich sends and context reads using the same setting; already accepted bodies remain plain-displayable, current readers can still see their safe marker, and records do not need a backfill. To deploy an older reader that does not know the field, disable the feature first; rich context is unavailable until an updated reader is restored. No production credentials, new table/index, or change to public default profile.

Require two separate Cognito players with live WSS, native reconnect, compiled typed SDK, no target data in shared bytes, changed-target/retry tests and authority ordered before commit/disclosure, and disabled-feature and existing snapshot compatibility on the pinned local AWS Emulator and real TLS Valkey. These qualify this owned profile only: no real AWS, general rich event parity, production load or Unity/Unreal validation.

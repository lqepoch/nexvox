# GameLift placement design record

**Outside the NexVox chat runtime.** The unused pure prototype and its tests
were removed because neither executable nor any supported caller used them.
The rules below remain proposed requirements for a separately owned gameplay
control plane, not implemented capabilities or evidence of deployment. They
extend the durable placement-ID rule in [AWS integration](aws-integration.md), not the native
Server SDK's process lifecycle. Game placement belongs to a gameplay control
plane, not a prerequisite for NexVox chat. WebSocket connect, reconnect and
subscribe neither initiate a placement nor consume a GameLift PlayerSession.
The Managed EC2 topology alone does not confer authority over a gameplay queue.

## Confirmed constraints and proposed state

- Commit an application intent and its unique provider placement ID **before**
  transport submission. Same authorized intent and canonical command replay
  the original ID and status, only after confirming authority over the
  **stored** target and epoch. Do not substitute a re-resolved latest target
  or recompute the fingerprint with that target. Revoked or unavailable
  original authorization fails closed without redirect and without revealing
  a conflict. Only an authorized same-key request whose canonical command
  changed returns a sanitized intent conflict.
- Reconcile timeout or interruption against that **same** ID and immutable
  target. This is not permission to call Start again. AWS documents that its
  caller-supplied placement ID is globally unique across Regions, may not
  be reused, and accepts 1–48 ASCII letters, digits and hyphens.
  [AWS StartGameSessionPlacement](https://docs.aws.amazon.com/gameliftservers/latest/apireference/API_StartGameSessionPlacement.html)
- Model the intent contract in the separate gameplay owner, not in chat or a
  transport adapter. A verified
  actor enters an explicit tenant/intent authorization check before any store
  read or write; foreign, unknown or concealed requests must not disclose an
  ID or state. A separately trusted worker can only dispatch to the immutable
  target already authorized for that intent. No raw queue or endpoint from
  caller and no fallback account, queue or Region.
- Key the durable record by canonical tenant plus bounded opaque application
  intent key. It holds an immutable fingerprint of the canonical gameplay
  command, principal and trusted target ID/config epoch, an assigned provider
  ID, status and revision. A separate uniqueness invariant rejects collisions
  across tenant keys before sending. A future implementation needs an allocator and a durable compare-and-swap
  store; a fake proves neither durability nor global uniqueness. Persist no raw provider errors, endpoints, secrets,
  player tokens, or personal information.

| State | Event | Proposed decision |
|---|---|---|
| Missing | Authorized new intent | Atomically reserve application key, fingerprint, original target, provider ID and revision; no transport effect. |
| Reserved | Authorized worker and exact revision | Durably CAS to submission-uncertain, then return one Start proposal to the confirmed CAS winner. If CAS reply is ambiguous, return no Start proposal. |
| Submission-uncertain / Pending | Restart, lost reply, unknown/missing lookup, caller cancellation | Never issue another Start. Reconcile by exact ID and original target only, within configured deadlines and attempt budget. Cancellation stops local work, not provider placement. |
| Submission-uncertain / Pending | Matched authoritative observation | PENDING records observation, not success; validated terminal evidence can advance to an immutable terminal state. |
| Reconcile-held | Matched, authenticated terminal observation | FULFILLED, CANCELLED, TIMED_OUT or FAILED may resolve the record, but duplicate or pending events never unpause active Describe. Unknown/wrong-scope evidence fails closed. |
| Known terminal | Duplicate or stale observations; same intent retry | No-op or return original authorized state. Stale pending cannot regress; conflicting terminal facts preserve the first confirmed terminal, return no replacement, and raise a sanitized investigation signal without raw provider payloads. No automatic replacement. |

One pure decision proposes at most one effect; this is not a provider-call
guarantee. Activation requires a trusted dispatcher that consumes the
CAS-winning proposal at most once in process, never persists it for later
replay, reauthorizes the same stored target and epoch before dispatch,
and disables SDK and transport-level retry/resend for Start. A crash before
consumption or a revoked original target yields no provider call and no
redirect. Measure these as independent adapter gates; a CAS test alone
proves none of them. Resume
from current committed revision after CAS contention within the same
budget. Exhaustion enters reconcile-held: pause active Describe without
implying provider failure. Only matched authoritative terminal evidence
may resolve the held record; duplicates or PENDING do not unpause it. Conservatively,
a crash after the CAS but before dispatch can leave the intent held despite
no actual request. This proposal trades liveness for preventing duplicate submissions; it does
not provide exactly-once transport. A proven
pre-transmission error classification or a separate withdrawal design
would require review before allowing another path.

AWS exposes PENDING and four terminal statuses. FULFILLED is not chat
readiness, client delivery or permission to reveal connect details. A local
deadline is not provider TIMED_OUT. Stop is not part of this design record.
An eventual Stop design must distinguish canceling a pending placement from
terminating an already-running game that races cancellation.
[AWS placement status](https://docs.aws.amazon.com/gameliftservers/latest/apireference/API_GameSessionPlacement.html),
[AWS StopGameSessionPlacement](https://docs.aws.amazon.com/gameliftservers/latest/apireference/API_StopGameSessionPlacement.html)

AWS discourages continuous Describe polling for production. A later
activation needs authenticated queue notifications and bounded same-ID
Describe repair, or a separately qualified recovery model. No assumption
about provider retention, event order, or when not-found is permanent.
[AWS DescribeGameSessionPlacement](https://docs.aws.amazon.com/gameliftservers/latest/apireference/API_DescribeGameSessionPlacement.html),
[AWS queue event types](https://docs.aws.amazon.com/gameliftservers/latest/developerguide/queue-events.html)

## Acceptance matrix

| Gate | Required evidence |
|---|---|
| Pure deterministic tests | Canonical same-intent replay; mutation conflict; conceal other tenant; provider-ID collision before effects; bounded input; mapped terminal statuses; duplicate/mismatched/reordered observations; distinct local cancel, provider timeout and held states; no new ID or Start after unknown lookup. |
| Synthetic CAS and restart | Two contenders yield only one effect; simulate crashes before reserve, after reserve, after CAS but before send, and after simulated send with discarded reply. Ambiguous CAS never sends; restart of uncertain intent only describes original target/ID. Stale revisions fail without partial writes or data leaks. |
| Future adapter and persistence | Verify authority and durable uniqueness beyond process boundaries; credential-free SDK request and error contracts, no implicit SDK retries or default/fallback target; notification authentication, bounded worker and timeout behavior; no scanning. No production support claim. |
| Separately approved hosted proof | Disposable queue and target, pinned build, bounded budget and cleanup. Verify actual Start observation and lost response reconciliation, notifications, managed process activation and shutdown; WebSocket connect/reconnect does not change player-seat count. Keep provider/network proof separate from fake tests. |

## Unresolved decisions before activation

- Which separate gameplay service owns placement and what actor or event may submit.
- Canonical gameplay inputs; account/Region/queue approval, durable store and
  globally safe allocation and tombstone retention. Provider ID is never
  reusable merely because an application key expired.
- Event ingress authority and ordering, durable per-queue scheduling and
  Describe budgets, long-lived unknown/not-found or provider retention.
- Explicit replacement policy after a **confirmed** terminal failure; remote
  cancellation authority and fulfilled-race semantics; disclosure of endpoints
  or player tickets, if ever needed.

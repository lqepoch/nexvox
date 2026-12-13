# ADR-0016: Bounded durable outbox discovery

**Status:** Proposed; design only. No schema, IAM or deployment change.

## Context and decision

The known-key outbox lease adapter is not a queue: a worker must be able to
find a committed job even when a process dies before sending an advisory
hint. Keep the isolated V2 job as the state and lease authority, and propose
**explicit transactional due markers** for the first durable discovery
candidate. Advisory hints may reduce latency but convey no authority or
completeness. Do not use Scan, table-wide listing, expiry deletion, or an
unbounded secondary lookup. Do not apply this scheme to active V1 rows.

| Candidate | Benefit | Cost and residual risk |
|---|---|---|
| Sharded sparse GSI; keys set/removed atomically on the V2 job | No separate application row or settlement transaction; keys-only index; existing job predicate remains authoritative | GSI propagation is eventual without a completion watermark. A page can finish before a committed row appears. Repeated full due-prefix sweeps, lag/missing-index/backfill gates and independent hosted proof would still be required. Index projection and write capacity need sizing. |
| Sharded base-table due markers (**proposed**) | Atomic state/marker changes and strong reads on each due-key page; reconstructible querying after a lost notification or restart | More write work, contention on claims/settlement, separate schedule capability and reconciliation costs; strong pages are **not** a cross-page snapshot. Measure before any rollout. |

References: [AWS GSI behavior](https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/GSI.html),
[read consistency](https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/HowItWorks.ReadConsistency.html),
[write sharding](https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/bp-indexes-gsi-sharding.html).

## Keys, state transitions and isolation

- Internal, versioned due partitions: `TENANT#<tenant>#DUE#<version>#<shard>`;
  sort key: zero-padded, bounded UTC epoch nanoseconds followed by canonical
  message ID. Specify signed/time range validation and byte order in the
  adapter contract; reject invalid encodings, never cast or wrap. A due
  query uses PK equality and an inclusive SK upper bound for a captured
  cutoff; no filter, unbounded time buckets or global partition. Markers
  contain only key, job ID and schedule revision, not body, owner or receipt.
- Assign the shard by stable hash over the canonical message ID, modulo a
  fixed tenant configuration. Initial qualification cap: 16 shards per
  tenant version and at most two adjacent versions during a reviewed
  transition. These are bounds, not evidence of sufficient capacity. An
  attacker-controllable ID must not determine placement; use a server-assigned
  ID or keyed stable hash. Select a version from trusted config and keep it
  on the job; do not change modulo in place. Reject new writers on an
  unvalidated configuration.
- Initial accept writes message, receipt, V2 job and pending marker in one
  transaction. A logical retry returns the same receipt without a second
  marker and without changing the intent digest. If the reply is ambiguous,
  settle acceptance only by reading the existing receipt; transport tokens
  are not durable application idempotency.
- Claim of a due job checks the known job key, state, schedule revision, due
  time and worker clock constraints. On success it increments generation
  and schedule revision and schedules lease expiry atomically. Retry
  replaces the expiry marker with its new due time. Acknowledgment after
  confirmed publish, or exhaustion under the bounded attempts contract,
  removes the marker atomically. Each remaining eligible or leased job has
  one current marker; no terminal job is scheduled. A full lease still
  yields an expiry marker so a crashed process cannot strand the job.
  Retry/ack match tenant, owner and generation with current expiry rules;
  stale hints never increase generation or consume attempts. Preserve the
  stable message ID for client deduplication after ambiguous publish.
- One conditional job update plus conditional source marker removal and
  destination marker creation; coalesce to one conditional marker update
  when old and new keys are equal. Use the job update condition rather than
  a separate check on that same item. Ambiguous moves/settlements reconcile
  exact job generation, state/version and marker before reporting success;
  never perform unconditional corrective writes. Keep attempt exhaustion in
  the existing flow. [AWS transaction constraints](https://docs.aws.amazon.com/amazondynamodb/latest/APIReference/API_TransactWriteItems.html)
- Separate credentials: discovery reads only authorized tenant's DUE
  partitions via strongly consistent Query; no principal supplied partition
  string, body, publisher authority or marker writes. Scheduler mutations
  (including claim/retry/settlement) get a **separate** reviewed capability:
  exact table, allowed tenant OUTBOX and DUE prefixes, minimum underlying
  actions, and transaction context. Do not broaden the known-key lease role
  to inherit this access. Sender's transaction rights add only the new marker
  namespace; publisher body reads remain separate and reauthorized. Leading
  key restrictions cannot verify sort keys or predicate correctness;
  application validation is required. Require separately reviewed IAM allow
  and deny proof before attachment, including failure return modes.
  [AWS fine-grained conditions](https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/specifying-conditions.html),
  [transaction IAM](https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/transaction-apis-iam.html).

## Bounded scheduling and recovery

Schedule only an explicitly enabled tenant registry; no enumerate-all-tenants
side effect. Weighted round-robin by enabled tenant, then version/shard,
reserving each tenant a page turn despite a noisy tenant. Initial qualification
caps are 64 evaluated items/page, one page per lane turn, four in-flight
queries per worker, and 250 ms per request plus a bounded overall turn.
Throttle a failing lane with bounded jittered backoff, not global stalling.
Capacity-plan aggregate replica concurrency, tenant count and shard fanout
before raising limits. Apply bounded admission, avoid permanent silent
drop of work, and fail readiness with a useful signal when lag exceeds the
agreed budget.

A checkpoint is internal typed state bound to tenant, shard, version,
sweep epoch, cutoff, and exact query shape; populate it only from validated
LastEvaluatedKey for that partition. Continue on a nonempty key even if no
items were returned. Persist progress only after all page items are examined
(or durably deferred); crash before checkpoint replays a page harmlessly.
Resume with the same cutoff. When exhausted, start the next sweep from the
start with a fresh cutoff. On expiry, invalid checkpoint, corruption, or
bounded sweep timeout, restart safely from that shard's start, not from an
advanced timestamp. A marker inserted behind a cursor or a failed claim
will be revisited by the next complete sweep even when no hint survives.
The progress claim assumes bounded arrival/drain capacity and completed
sweeps; never call a repeatedly interrupted sweep healthy. Observe oldest
due age, time since last complete sweep, conflicts, throttles and tenant
budget exhaustion without IDs, body or secrets in metric labels or logs.
[AWS pagination](https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/Query.Pagination.html).

A malformed/obsolete marker cannot claim a job. Detect it with controlled
known-key reconciliation and conditionally quarantine it only after verifying
the referenced state; never blindly delete. Due queries cannot prove a marker
missing from an arbitrarily corrupted table. For backfill, restore and
cutover use a finite trusted inventory that covers all in-scope jobs, with
exact identity and state receipts verified from known keys. No complete
inventory means no cutover, not Scan as a fallback.

Stop ordinary discovery before rollback; quiesce and fence writers,
schedulers and active leases. Reconcile the bounded manifest including jobs
created since switch, faithfully preserve current state/generation and
recreate or retire the matching markers atomically with the layout transition.
Never enable competing layouts, simply flip off the poller, or remove
unreconciled state. Keep markers recoverable until approved cleanup, and do
not enable TTL as a correctness mechanism.

## Acceptance gates

1. **Offline contract and deterministic model:** exact key/clock bounds,
   finite registry and cursor validation; compare every insert/claim/retry/
   ack/exhaust condition and same-key transition; crash before/after
   every transaction and cursor checkpoint; dropped, reordered, stale and
   forged hints; late insert behind cursor, empty page with continuation,
   latency/jitter and competing tenants. Under admitted load show every
   eligible job revisited and zero wrong-tenant, wrong-generation or terminal
   publications; demonstrate restart and manifest-based rollback.
2. **Pinned official DynamoDB Local, loopback only:** verify genuine
   transactions, strong pages, contention, stable receipts and exact marker
   counts after replay/conflicts, monotonic ownership, claim expiry and
   retry/ack. Inject ambiguous HTTP response and prove exact reconciliation;
   emulator has no IAM, capacity or hosted latency authority.
3. **Hosted CI without AWS credentials:** required formatting, race, static
   policy fixtures and schema plan assertions; exercise bounded overload;
   no table replacement, open IAM attachment, unaudited data migration or
   cloud deployment in CI.
4. **Separately approved disposable AWS trial only:** verify allow/deny for
   base Query, cross-tenant and message/receipt exposure under success and
   conditional-failure returns, scheduler/writer scopes, measured capacity
   and due lag under realistic skew/load, alarms and rollback plus bounded
   teardown. Document numerical load and lag goals before running. No
   provisioning, IAM access or production rollout follows from this ADR.

## Protected World: transaction-only prerequisite (#382)

The owned protected writer uses a separate V1 namespace:
`TENANT#<tenant>#PROTECTED-DUE#1#<route digest>#<hex lane>`. The full
typed tenant/world/channel supplies the route digest; the server-assigned
message ID selects one of sixteen fixed lanes. The sort key uses the same
bounded UTC nanosecond convention as the ordinary due planner. Neither job
schedule revisions nor resume cursors are interchangeable across domains.

New grant-fenced writes put the content-free marker in the original
message/outbox/receipt transaction. The marker keeps its original acceptance
time during reservations and while publishing is uncertain. Exact durable
broker confirmation removes it in the same transaction; this is not
WebSocket delivery. Unindexed historical jobs may still drain through the
existing fenced path. An absent marker does not imply all historical work
was indexed. Do not enable a reader, scan the table, replay unfinished
publishes, or publish based on the marker alone. An ambiguous send remains
held; a future bounded repair pass must distinguish it from a reservation
that never began publishing.

Rollback to the older owned writer remains wire- and Streams-compatible,
but can leave stale rows and newly unindexed jobs. Do not enable repair
across mixed writer versions or restore until exact reconciliation and
coverage of the in-scope inventory are demonstrated. This prerequisite
does not change deployed IAM. The signed AWS Emulator is the allowed
integration environment for this protected path; it proves neither AWS
authorization nor managed retention, load, or multi-shard behavior.

The optional audience-fenced acceptance path captures the authoritative
viewer revision in the same transaction as acceptance. Its message,
outbox, and receipt schemas are distinct: older unpinned workers must not
hydrate an audience-bound item or return its receipt. A typed publisher
may select only the exact immutable topic of the pinned revision; it must
not substitute the current revision after an intervening authority change.
The old ordinary/leased owned-stream entry is explicitly incompatible
with this writer until its typed publication boundary is wired and tested.
Protected local acceptance, an attempt callback, and actual WebSocket
receipt remain separate evidence.

For the explicitly selected signed-emulator `owned-due-writer-v1`, the
audience-bound lane namespace is separate from unbound V1 markers. The
message table has no physical Stream source. The shared protected host
keeps authenticated ingress, readiness, pinned publication and shutdown
ownership; the repair worker alone queries the fixed due lanes for that
route. Its conditional control row provides an independent repair epoch
and gates every claim and pre-publish write. A sweep can restart from its
first lane after takeover without reopening an ambiguous publish. The
initial local rate is one candidate per turn and is not a production
capacity result. This profile does not cut over, migrate, or replace the
existing Stream writer.

Owned repair scheduling interleaves the 16 lanes without exceeding one
candidate per turn. Each lane keeps one independently authenticated
continuation and fixed cutoff until its sweep completes, with at most one
64-row page buffered per lane. Takeover discards these local cursors; it
starts from durable marker keys under the new fenced owner epoch. A
deterministic backlog test keeps 1,000 held hints in one lane and requires
another lane's eligible hint to receive its first turn without draining the
backlog. This is a scheduler property, not a measured wall-clock SLO,
provider throughput proof, or same-lane oldest-eligible bound.

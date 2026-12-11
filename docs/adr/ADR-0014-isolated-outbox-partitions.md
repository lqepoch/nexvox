# ADR-0014: Isolate outbox partitions before granting worker IAM

**Status:** Proposed for review. No live data to migrate has been identified.
No schema, role, table, deployment, or hosted IAM check is authorized by this ADR.
This refines [ADR-0008](ADR-0008-dynamodb-storage.md) and retains the delivery
semantics in [ADR-0009](ADR-0009-message-delivery-semantics.md).

## Decision

| Item | v1 | Proposed v2 |
|---|---|---|
| Durable message | `TENANT#<tenant>#MESSAGE#<id>` / `MESSAGE` | Unchanged |
| Send receipt | `TENANT#<tenant>#SEND#<hash>` / `RECEIPT` | Unchanged |
| Outbox | `TENANT#<tenant>#MESSAGE#<id>` / `OUTBOX` | `TENANT#<tenant>#OUTBOX#<id>` / `OUTBOX` |

Each v2 outbox item has an explicit layout/schema marker and contains routing
and lease metadata only. It never contains a message body, token, or private
receipt. Reserve the entire outbox partition namespace for this classification;
a different sort key under it must not weaken this rule. Keep canonical tenant
and message IDs and exact known-key lookup. A separate outbox table offers a
stronger resource boundary, but is not required to isolate this namespace and
adds another table to provision, operate, and recover.

**Why not just filter attributes?** `dynamodb:LeadingKeys` matches the partition
key, not the sort key. On a shared v1 partition, the worker can address both
sibling rows, even if the application never does. `dynamodb:Attributes` restricts
attributes used by the request; it does not filter a full-item response.
`UpdateItem` with `ALL_NEW` can expose the message body, and a conditional-failure
return mode can expose item contents too. A policy also cannot require the
adapter's ownership expression. The settlement-only output rejects `ALL_NEW`;
it cannot authorize the current full claim path. See [DynamoDB IAM conditions](https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/specifying-conditions.html)
and [transaction authorization](https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/transaction-apis-iam.html).

## Write, claim, and discovery contracts

- **Writer:** Add the exact v2 outbox prefix to the selected tenant's
  transactional `PutItem` allowlist. Keep the receipt-only, strongly consistent
  `GetItem` reconciliation path. One conditional transaction still writes
  exactly one message, one durable receipt, and one active outbox row. Do not
  independently commit a message and enqueue a job. DynamoDB commits all
  transaction items or none. [TransactWriteItems](https://docs.aws.amazon.com/amazondynamodb/latest/APIReference/API_TransactWriteItems.html)
- **Idempotency:** The durable receipt key, canonical intent digest version,
  and original ID/time are invariant across layouts. The outbox layout marker
  must not change the intent digest or result in a new receipt. A replay of a
  v1 receipt returns its original result without creating a v2 job. The SDK
  client request token is tied to the **exact** transaction, including layout
  and item keys; it is not a cross-layout or long-term idempotency key. AWS's
  transaction token window is 10 minutes. [Transaction idempotency](https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/transaction-apis.html)
- **Worker:** Grant only tenant-scoped base-table `UpdateItem` on the dedicated
  outbox prefix, with a known attribute allowlist and explicit return-value
  conditions. Review `ALL_NEW` only for successful claims on metadata-only
  rows; settlement returns `NONE`, and failure must not return old data. Verify
  each mode against real IAM before attaching any policy. No message or
  receipt permission, table administration, or transaction in the worker
  role. If publishing needs a message body, give a trusted publisher a
  separate projected read capability after reauthorization, not via the
  lease role. Tenant isolation is a policy boundary; a trusted worker still
  owns claim, retry and acknowledgment checks. DynamoDB compares the clock
  values supplied by workers; it does not supply lease time.
- **Discovery:** Start with injected known keys for local qualification.
  A production due-job loop needs a recovery path that finds committed jobs
  even if a post-commit hint is lost. Specify bounded tenant/shard due-key
  pages and resumable cursors before enabling one. If a sparse index is chosen,
  use a separately authorized, metadata-only reader; an eventual result is
  just a hint and never authority to claim. The base key's due/owner/generation
  predicates decide. No unbounded Scan, global hot due key, TTL-based
  correctness, or new GSI/stream in this decision. [DynamoDB read consistency](https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/HowItWorks.ReadConsistency.html)

## Transition and rollback simulation

Use v2 for new deployments only after review; there is no live cutover planned.
For a future v1 data set, first simulate against a finite manifest of synthetic
keys, including pending, leased, expired, published, exhausted, and unknown
write-result cases.

1. Quiesce writes and both workers; reconcile ambiguous commits and explicitly
   verify no active leases remain. Capture the source manifest and a restore
   checkpoint. For each known key, conditionally copy to v2 and tombstone the
   v1 job in **one transaction**. Require the observed source revision/state
   and an absent destination, and carry due time, attempt count, generation and
   terminal status unchanged. A repeated move may succeed only by reconciling
   its matching tombstone and destination. Quarantine mismatches; preserve
   both records for review. No dual-claim interval.
2. Before resuming writes, reconcile logical identity and current state for
   every manifest entry, not just row counts. Fence old writer deployment identities and
   worker authorization before opening the new layout. Prove no job is activatable in both layouts, and no old lease can
   acknowledge a moved or reclaimed job. A restored system runs the same
   reconciliation before marking ready.
3. To roll back, quiesce and fence v2 first. Invert the transaction with the
   **current** generation, due time and terminal state, including jobs created
   only under v2 after cutover. Restore only verified v1 jobs and tombstone v2.
   If inventory or reconciliation is incomplete, remain quiesced; switching
   a flag alone can orphan jobs or cause duplicate publication. A broker
   acknowledgment is not a client receipt; duplicates after ambiguous
   publication remain possible and use the unchanged message ID for deduplication.

## Required executable acceptance checks

| Harness | Required assertion |
|---|---|
| Go adapter request-contract tests and verified DynamoDB Local | v2 writes three items atomically; all key and schema markers match; cross-layout replays and ambiguous replies preserve the receipt; conflicting payloads never write a second outbox row. Claim targets only v2, concurrent claims admit one owner, old/foreign fences cannot settle, and only confirmed broker acknowledgment maps to published. |
| Local migration fixture with injected failures and bounded manifest | Stop before/after each move transaction and resume without losing a job or activating two. Preserve final/retry state and generation through rollback, including v2-only arrivals. Dropped or stale discovery hints do not bypass eligibility or strand an otherwise recoverable committed job. |
| Terraform format/validate and credential-free mock fixture | Writer retains receipt-only read and exact tenant-scoped transactional puts. Worker is unattached and only targets the approved v2 prefix and attributes. No provider work outside mocks; no default role attachment, GSI, TTL, stream, or table replacement. Any later planned deployment is a separately reviewed change with no table delete/replace. |
| Explicitly approved disposable AWS IAM proof, after local gates | Allow the intended v2 claim and non-returning settlement. Reject message and receipt keys, foreign tenants, unauthorized operations, and disallowed return modes on both success and failure. Verify neither success nor conditional failure can disclose a body. Capture scoped policy and sanitized results, then tear down under an approved limit. Mocks and DynamoDB Local cannot establish this gate. |

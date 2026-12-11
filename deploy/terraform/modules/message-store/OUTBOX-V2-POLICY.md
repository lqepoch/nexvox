# Unattached V2 policy candidates

These outputs are null by default. Setting
`enable_outbox_v2_policy_candidates = true` renders JSON for the same tenant
as the V1 writer output, but does not attach IAM, change the table or select
the runtime layout. Do not combine writer and worker capability, or add
broader permissions to the worker principal.

The writer permits the individual puts of the append transaction on the
selected tenant's MESSAGE, SEND and OUTBOX namespaces. GetItem is scoped to
the SEND partition prefix; the Go adapter requests strong consistency.
Neither the sort key nor the strong-read flag is constrained by this policy.
The prototype does not enforce the transaction's cardinality, existence
predicates, schema or data classes: trusted V2 writers must keep the OUTBOX
namespace metadata only and SEND restricted to receipts.

The worker grants no standalone reads, scanning, publishing or discovery.
Its UpdateItem grant limits the **partition key** and request attribute
names, not response content or the sort key. Claim currently requests
ALL_NEW; settlement requests no returned row. Only permit this candidate
on a namespace independently verified to contain solely metadata.
An attribute condition cannot prevent ALL_NEW from returning a
misplaced payload. The current adapter sends
ReturnValuesOnConditionCheckFailure=NONE, but do not infer enforcement of
every success/failure flag combination from the JSON or the emulator. Role
attachment is blocked until hosted IAM verifies that each real request is
accepted as intended and disallowed failure return modes cannot disclose
data. In particular no worker should read sibling message/receipt items
even on failure. IAM does not require existence, an exact update
expression, ownership, generation, or expiry; a trusted worker and
conditional application updates remain essential. No data-moving operations
or DUE discovery permissions are granted.

Review [AWS fine-grained conditions](https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/specifying-conditions.html),
[transaction IAM](https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/transaction-apis-iam.html)
and [DynamoDB authorization reference](https://docs.aws.amazon.com/service-authorization/latest/reference/list_dynamodb.html).
Test the exact SDK methods with a separately approved disposable environment:
same-tenant direct receipt read, three-row append, claim and settlement;
deny foreign rows, wrong prefixes, direct Put, enclosing worker transaction,
unapproved request attributes, broad and old-item return modes, and any
standalone message/receipt read. Explicitly test absent versus present return
flags and conditional failure alongside ALL_NEW on success. These
credential-free JSON fixtures do not prove AWS authorization.

# DynamoDB Local outbox proof

This opt-in test uses the official **DynamoDB Local 3.3.2** Amazon distribution,
not a mock and not the hosted AWS service. Use Linux x86-64, Java 21, Go 1.27.5
and a warmed Go module cache. No admin permissions or real AWS credentials
are needed. Ordinary `go test ./...` runs the endpoint-guard tests but skips
the emulator-dependent tests.

[AWS download and checksum links](https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/DynamoDBLocal.DownloadingAndRunning.html)
point to a rolling release URL. The runner pins SHA-256
`7a94eb65f81aee270738751a4e5e3e6a7ad02a5d25194f55b83e08ec2ba6342b`, which matched
both the AWS checksum link and a local download reporting version 3.3.2.
It refuses a changed archive; do not repin until the official digest and
loopback launcher have been reverified.

```sh
curl --fail --location 'https://d1ni2b6xgvw0s0.cloudfront.net/v2.x/dynamodb_local_latest.tar.gz' \
  -o /tmp/dynamodb-local.tar.gz
NEXVOX_DYNAMO_LOCAL_ARCHIVE=/tmp/dynamodb-local.tar.gz tests/integration/dynamo/verify.sh
```

The stock CLI has no documented bind-address flag. The digest-specific
test launcher's guarded reflection modifies the single **stopped** Jetty
connector before startup, binds literal `127.0.0.1:0`, and checks the underlying
socket before exposing the chosen port. It fails on any unexpected server
shape, never starts the wildcard CLI, disables telemetry, and runs in memory.
The Go SDK v2 client uses an explicit fixed loopback resolver, dummy
credentials, no proxy or redirects, and a second check at TCP dial time.
The runner stops its child and scrubs its temporary directory on exit.

The proof covers a real transaction, idempotent replay without a partial
write, conflicting intent, tenant point-key separation, exclusive concurrent
claims, retry timing, stale owner generation, one successful concurrent
acknowledgment, and final-attempt crash exhaustion. It does not show hosted
IAM, traffic limits, service durability, multi-region behavior, production
clock skew, deployed worker discovery, or delivery receipts. See
[AWS's documented emulator differences](https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/DynamoDBLocal.UsageNotes.html#DynamoDBLocal.Differences).


The same launcher also exercises the dormant scheduled V2 planner requests in
their owning Go package: accept → strong due query and exact pending-row read →
claim → retry → reclaim → ACK. A test-only marker revision mismatch must fail
the marker condition and leave the job and both marker positions unchanged.
The suite restores that synthetic marker and verifies stale claim/ACK rejection,
no partial replay writes, exact receipt/message preservation, and terminal marker
removal. This is a fixed small emulator contract test, not a workload benchmark.
It does not execute a worker, publish to a broker, authorize a caller, or grant
any runtime/hosted capabilities.

# DynamoDB Local outbox proof

This opt-in test uses the official **DynamoDB Local 3.3.2** Amazon distribution,
not a mock and not the hosted AWS service. From the repo root, use Java 21,
Go 1.27.5, the target's C toolchain for Go race builds, and warmed Go caches.
The pinned archive contains native libraries for Linux and macOS amd64/arm64
and Windows amd64. The same Go command is used on every supported host; Linux
amd64 has native fixture evidence, and a cross-build alone does not qualify
Windows or macOS. No admin permissions or real AWS credentials are needed.
Ordinary `go test ./...` skips the emulator-dependent tests.

[AWS download and checksum links](https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/DynamoDBLocal.DownloadingAndRunning.html)
point to a rolling release URL. The runner pins SHA-256
`7a94eb65f81aee270738751a4e5e3e6a7ad02a5d25194f55b83e08ec2ba6342b`, which matched
both the AWS checksum link and a local download reporting version 3.3.2.
It refuses a changed archive; do not repin until the official digest and
loopback launcher have been reverified.

```text
go run ./tools/local-test dynamodb --archive "/path/to/dynamodb-local.tar.gz"
```

The stock CLI has no documented bind-address flag. The digest-specific
test launcher's guarded reflection modifies the single **stopped** Jetty
connector before startup, binds literal `127.0.0.1:0`, and checks the underlying
socket before exposing the chosen port. It fails on any unexpected server
shape, never starts the wildcard CLI, disables telemetry, and runs in memory.
The Go SDK v2 client uses an explicit fixed loopback resolver, dummy
credentials, no proxy or redirects, and a second check at TCP dial time.
The Go launcher starts children directly, scrubs ambient credentials and
proxy options, and removes its owned temporary directory on exit.
`Loopback.java` is the in-JVM provider shim, not a separate test entrypoint.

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

## Opt-in DynamoDB Local → Valkey → cross-node WebSocket

On Linux amd64 only, pass the absolute path of the optional pinned Valkey binary archive:

```text
go run ./tools/local-test dynamodb --archive "/path/to/dynamodb-local.tar.gz" --valkey-archive "/absolute/path/to/valkey-9.2.2-jammy-x86_64.tar.gz"
```

The optional launcher checks the same Valkey 9.2.2 archive digest pinned in
[the realtime load fixture](../../../tools/realtime-load/testdata/valkey-9.2.2-jammy-x86_64.tar.gz.sha256)
and extracts only the server into its private workspace. The test binds the
two app nodes and Valkey to IPv4 loopback, uses one subscribed socket on the
receiving node and an in-memory DynamoDB Local table. It exercises the explicit
known-key **unscheduled** V2 outbox adapter: atomic accept, independently
confirmed lease, exact immutable body hydration, Valkey fanout with the same
message ID/body/acceptance time over WebSocket, then fenced acknowledgement.
It also discards a successful real Local claim response at the fixture port
and verifies no body read, broker call, retry or settlement is authorized.
This is fixture behavior, not activation of durable dispatch or scheduled
discovery, and not an application delivery/read receipt or a cross-system
transaction. No hosted AWS, load, production capacity or exactly-once claims.

## AWS Emulator integration (default for AWS API testing)

Start the current signed [AWS Emulator](https://docs.aws.amazon.com/emulator/latest/userguide/) on
owned IPv4 loopback with request authentication enabled and telemetry off. On
Windows or macOS use its documented Docker setup, exposing only loopback and
mounting that instance's state directory. Use one dedicated emulator instance for
the test run; do not point this at an existing database or share the instance.

Pass the absolute per-port state directory containing this run's
`ca.pem` and `emulator_credentials`. The same Go command works without an
OS-specific script:

```text
go run ./tools/local-test dynamodb --emulator-dir "/absolute/path/to/.aws/emulator/9297"
```

The launcher derives the literal loopback port from the directory and requires
verified TLS and the emulator's simulated STS account before it runs tests.
It uses only the generated temporary credential pair, waits for synthetic test
tables to become ACTIVE, and runs the existing protected-session, REST acceptance
and JSON/Protobuf WSS tests. In the protected WSS suite, the same emulator also
issues a real Cognito access token from a temporary test user pool, using a public
app client and authorization code with S256 PKCE. The existing verifier checks the
exact issuer, app client and required custom chat scope, and the suite rejects an
ID token and a reused authorization code. The unchanged access token and the
pool's loopback JWKS drive the DynamoDB identity binding and protected WSS cases.
The test does not cover a real browser UI, public DNS, MFA or deployed AWS.
The Go launcher does not start or install the emulator, read
ambient AWS profiles, or fall back to DynamoDB Local. The [AWS Emulator workflow](../../../.github/workflows/aws-emulator.yml) runs
this same command on supported changes and on demand. It pins the signed
Linux package, uses a private per-job home and does not use AWS credentials
or public AWS API endpoints. The archive commands above are independent,
historical DynamoDB Local comparisons, not the AWS integration CI path.
With the pinned Valkey archive, the same Go runner also verifies a protected
World audience grant across two native broker nodes. The receiving node uses
an independent strong DynamoDB observation; stale or expired topic revisions
are blocked on original TLS 1.3 JSON and Protobuf sockets while ordinary
traffic still works. One serial route owner refreshes independently of
socket writes; denied grants close the route locally and a held refresh does
not extend its previous lease. The protected formal host test also uses the
same pinned Valkey binary over authenticated TLS: an independent owned
producer forwards one exact DynamoDB-claimed protected envelope, and the
subscribed client checks the real frame. A reserved claim can be explicitly
recovered after expiry only if no broker attempt started. Once a durable
publishing marker exists, an uncertain result is held, not automatically
replayed. Broker confirmation and peer receipt are checked independently;
no polling worker or product publish switch is enabled. This does not prove
fleet-wide revocation or exactly-once peer delivery.

This verifies a local AWS API simulation, not live AWS, production IAM, or
deployment readiness.

The protected World write check uses exact issued-session and account binding
conditions in the same transaction as the message, outbox, and receipt. Failed
or uncertain writes cannot expose an earlier receipt without a coherent snapshot
of current authority. Its protected message and pending outbox rows are
physically separate from the ordinary v1 and v2 keyspaces; neither ordinary
lease adapter can claim the protected intent. The protected writer cannot use
the ordinary history writer profile. This does not activate protected
dispatch or migrate existing fixture data. A separate loopback-only TLS case uses a Cognito PKCE
access token to obtain an opaque session and reach the opt-in protected REST
send route. The same runtime reads a protected World grant and the current
account binding together in one DynamoDB transaction for each new WebSocket
subscription. An absent or disabled grant denies even a valid Cognito-backed
session; an explicitly enabled, positive-revision grant allows its exact
tenant/world/channel. An explicitly scoped operator writer advances the
subscription or send grant in a conditional write. It cannot create an
already-provisioned row, roll the revision back, or update a sibling route.
The tests prove concurrent writes at the same revision yield one winner. No
public administration endpoint or IAM role is provisioned. The separate protected send fixture requires an independent grant on
the same exact route. Its positive revision participates in the acceptance
transaction and the coherent receipt replay check. A grant changed before
commit or before an uncertain replay is confirmed cannot disclose an old
receipt. A reopened grant uses a new revision and does not reuse an earlier
grant's receipt. This opt-in writer must not share a writable deployment with
an older writer that does not enforce the route fence. HTTP 202 only confirms
acceptance. The subscription grant is not active delivery, history, or send
authority. A separate loopback test runs two protected runtime instances with independent
connection registries, one official AWS Emulator table, and four native WSS
connections (the target and a same-tenant peer on each instance). An
exact-account writer cannot revoke the peer. The target's already-subscribed
idle socket closes on the writer instance after the generation transaction. A
bounded fixture reader consumes the owned table's DynamoDB Streams old/new
images. The remote registry checks the signal against a strong DynamoDB read
before closing its idle target socket. An unconfirmed future generation does
not notify either connection; both peer sockets retain unsubscribe/subscribe
access. Registry capacity is reclaimed after each physical close.

A second run leaves DynamoDB Streams disabled and supplies no wake signal to
the remote instance. Its optional owner-bound round-robin uses the same strong
read to detect the generation advance and closes the same target socket. Both
unaffected peers keep their original sockets. The worker has a bounded batch
and per-pass time budget and is joined during host drain. This is a loopback
path for a healthy authority. A third run enables an opt-in local freshness
lease and interrupts only the remote target's generation-read call at the
test's client boundary. DynamoDB remains the official AWS Emulator for all
healthy reads. Without a notification or a new target command, the receiving
instance closes its expired idle target. The close is observed while a controlled authority read is still pending. The other physical connections remain
usable; restoring the reader allows a new admission, never revival of the
closed incarnation. The lease starts at the authoritative read's beginning,
not its return, and cannot be renewed by a stale, unavailable, canceled, or
late result. The test does not simulate a managed AWS outage or establish a
production coverage or physical-close latency target.

This exercises the AWS SDK stream and generation reconciliation boundaries, not
a production stream consumer. It does not establish checkpoint or shard-split
recovery, stream retention guarantees, production IAM, protected publication,
Valkey fanout, or an AWS deployment.


On Linux amd64 the same official AWS Emulator runner can opt into the existing
two-node outbox/Valkey baseline, using the same pinned native archive:

```text
go run ./tools/local-test dynamodb --emulator-dir "/absolute/path/to/.aws/emulator/9297" --valkey-archive "/absolute/path/to/valkey-9.2.2-jammy-x86_64.tar.gz"
```

This uses an actual local Valkey server and the official AWS Emulator for
DynamoDB. The Linux AWS Emulator workflow includes this exact pinned archive. It proves the existing known-key outbox broker fanout and fenced ACK,
including response-loss behavior, for the legacy World path only. It does not
enable protected publication, measure cluster failover or prove capacity.

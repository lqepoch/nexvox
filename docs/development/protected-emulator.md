# Protected local emulator mode

Use this mode to run the formal protected service against an operator-owned local AWS Emulator. It is distinct from the `local` fixture mode. It does not start a production profile, create cloud resources, use the AWS credential chain, or contact an AWS service endpoint. It does not start or provision the local emulator or broker.

Start the binary with:

```text
nexvox --mode protected-emulator --stdin-config
```

Provide one JSON object on standard input, then close the input. Use an owner-controlled configuration source or a private process pipe; do not put PEM keys or broker passwords in arguments, logs, or the repository. Every field below is required, is a string, and occurs once. Unknown fields and trailing data are rejected.

| JSON fields | Required configuration |
| --- | --- |
| `emulator_directory`, `listen` | Absolute state directory for the authenticated AWS Emulator run, whose basename is its canonical port. It contains the run CA and emulator credentials. The NexVox listener is a literal `127.0.0.1:PORT`; port `0` requests an available port. |
| `tenant`, `world`, `channel` | The exact World route this process will serve. |
| `authority_table`, `directory_table`, `messages_table` | Three different local DynamoDB tables with string `pk` and `sk` keys. Provision the issuer/subject directory binding, active character binding, and independent World send and subscribe grants before serving. |
| `pool`, `client_id`, `scope` | The local Cognito `us-east-1` pool, intended app client, and required access-token scope. The logical Cognito issuer is fixed by the pool; keys are fetched over verified emulator loopback rather than from that issuer's public network address. |
| `stream_arn`, `shard` | The current generation of the message table's enabled `NEW_AND_OLD_IMAGES` stream and its sole shard. The checkpoint is written to the authority table, not to the stream being consumed. |
| `certificate_pem`, `private_key_pem` | NexVox server certificate including a `127.0.0.1` IP SAN and its matching private key. Install the intended CA at clients. |
| `broker_endpoint`, `broker_ca_pem`, `broker_namespace`, `broker_username`, `broker_password` | One literal loopback standalone Valkey endpoint using TLS 1.3 and authentication. Use its explicit CA and an isolated namespace beginning with `protected-world-`. |

A successful startup line reports the bound HTTPS address. It does not mean a client has authenticated or a World route is authorized. Clients exchange a Cognito access token for an opaque session valid for at most 30 seconds, then open TLS WebSockets with that session. The underlying credential or account binding can expire it sooner. The stream reader waits for a fresh route grant before dispatching. Runtime exits on an unresolved stream outcome instead of advancing past it. A persisted checkpoint acknowledges only the classified broker-side result, not delivery to every peer.

Run the signed, authenticated local integration lane using the repository's Go launcher:

```text
go run ./tools/local-test dynamodb --emulator-dir PATH --valkey-archive PINNED_ARCHIVE
```

This builds the formal command and exercises real Cognito login, HTTPS, DynamoDB Streams, TLS Valkey, native WebSocket delivery and process shutdown on supported test hosts. The child interrupt assertion is not wired on Windows. One pinned shard and a loopback listener do not qualify multi-shard scaling, managed AWS deployment, or broker failover.

## Optional isolated private fixture

The default command does not mount the internal private paths. On an owned emulator only, add one `private_test` object with `mode: "fixed-pair-v1"`, `authority_table`, `messages_table`, `writer_id`, `writer_epoch` (canonical positive decimal string), and `first` and `second` objects each containing `account`, `reference` and `incarnation`. Both private tables must be different from all three World tables and use the `nexvox-private-test-` prefix. Use disposable tables on the authenticated local emulator. Startup neither seeds nor clears authority or data. The operator must supply an exact private sender directory, canonical account incarnations, typed references, current writer control, read/write grants and both block rows.

The explicit profile enables POST paths under `/internal/test/private/`: `exchange`, `send` and `recent`. Use the private exchange, which issues a distinct audience from World, even when both use the same local Cognito app. Sender input is only the fixed peer reference, retry key and body; history accepts the fixed peer reference and limit 1–8. For the owned directory-routed integration mode, use `mode: "directory-pairs-v1"`
and omit both `first` and `second`. The same route handlers and named tables
apply. This mode checks the anchored private caller before resolving the typed
peer alias, then independently confirms its exact version, both account
lifecycles, and current send or history policy. It uses a separate audience
from fixed pair and World. Provision independent authority rows for every pair
before sending. This mode has no recipient notification, conversation list,
public contract, auto-provisioning, production retention or cloud deployment
support. The test refuses a route that changes after discovery; retry identity
is canonical-participant-scoped rather than alias-scoped.

For a separate bounded integrated World calibration on Linux amd64, add
`--world-wss32` to the explicit signed-emulator and pinned-Valkey launcher
command. The test runs the same child executable and opens eight native TLS
WebSockets each for four independently authenticated Cognito test users. It
reconciles eight paced World publications and one final marker on each
connection. The recorded duration is HTTP acceptance, not client delivery
latency. This opt-in does not qualify 1,000 connections, production or GameLift.


In the owned directory mode only, the newest verified item contains
`readReference`. POST it with the same `peer` to
`/internal/test/private/acknowledge`. It is opaque, bound to the original
private session and authorized conversation visibility, valid for at most
10 seconds and not transferable to another recipient/session or across
process restart. Acknowledging is explicit: reading history does not
write a marker. The response only acknowledges the caller's own position;
it is not a sender read receipt or an unread count. Fixed-pair mode does
not expose the path or reference.

## Optional one-route ephemeral group

Add a `group_test` object with `mode: "single-ephemeral-v1"`, `kind`
(`guild`, `alliance`, `party`, or `raid`), and `channel`. The host uses
the command's existing tenant, world, signed emulator authority table, and
TLS broker. There is no configurable group endpoint or alternate authority.
Provision an exact active definition, membership and a separate send grant
before publishing. Use the shared protected session and POST a body only
to `/internal/test/group/send`. Direct native client publish is not enabled.
A successful response means the ephemeral broker operation was confirmed,
not durable storage, delivery to every socket, or a retry key. This local
fixture does not opt into a group production profile.

## Optional timed event channels

On the combined, owned loopback profile, add `timed_events` instead of
`group_test`. The exact command tenant/world is the event scope:

```json
{
  "timed_events": {
    "app_client_id": "dedicated-machine-client-id",
    "scope": "nexvox-event-control/manage",
    "writer_id": "event-workload",
    "writer_epoch": "1"
  }
}
```

Use a dedicated Cognito client-credentials app client and scope distinct from
the player app. Keep the client secret on the game service, not in the NexVox
config or player SDK. An operator must provision the scoped, enabled writer
epoch in the existing authority table; the command never grants management
on startup. See the owned timed-event integration fixture for the grant setup,
and [the API contract](../../api/openapi/nexvox-v1.json) for machine control
at `/v1/control/chat/events` and protected player operations at `/v1/chat/events`.

The shared signed-emulator runner tests a real machine token, player session,
TLS WebSocket, and delayed Valkey publication after the event deadline. Expiry
does not depend on DynamoDB removing items. Discovery is a bounded active-event
window rather than a complete catalog, and sending is ephemeral with no automatic
retry. This profile does not qualify production AWS, multiple worlds, or engine
clients.

To add roster status to this same owned profile, set
`timed_events.member_status_enabled` to `true` (default `false`). Players
can POST up to eight unique roster account selectors to
`/v1/chat/events/{eventId}/member-statuses` using their protected player
session. The response omits unauthorized accounts and separates an observed
chat socket from recent confirmed event chat. Missing node coverage yields
`unknown`, not offline. This also starts a bounded ephemeral activity writer
using the existing TLS Valkey namespace; it does not use a second roster or
store chat contents. Roll back by disabling the option, without disabling
event channels or World.

### Receiver-only World gateway

For an owned second gateway on the same authority and TLS Valkey namespace, set
`world_role` to `gateway-v1` and omit `messages_table`, `stream_arn`,
`shard`, `private_test`, `group_test`, and `timed_events`. It exchanges and binds sessions
and receives authorized World publications, but does not mount the World send
route or construct a Streams reader. Omit `world_role` to retain the existing
combined test fixture; all three write/stream fields remain required there.

The signed integration test starts one combined command and one gateway, checks
that the gateway refuses the send route and that both original sockets receive
the same publication. This demonstrates role separation, not shard election,
managed AWS behavior, or production capacity.

## Optional World replies

Only the owned `world_role: "owned-snapshot-writer-v1"` profile permits
`world_reply_enabled: true`. Keep its explicit UTC `snapshot_from` and
the independently provisioned World history grant. The normal protected
World send accepts `replyTo` with the existing idempotency key, and
`POST /v1/chat/world/replies/context` accepts the reply's own `replyId`
with a protected player session. Disabled profiles reject the rich send
field and do not mount the context operation. Native World data and
bootstrap snapshots expose only a `reply: true` marker, not a quote or
target identifier. See [ADR-0025](../adr/ADR-0025-protected-world-reply-context.md)
and the signed integration lane. This setting does not enable production.

## Optional World report review

In the owned snapshot-writer only, add a `world_reports` object with
`cases_table`, `operator_directory_table`, `operator_client_id`,
`operator_scope`, `case_key` (a stable nonzero 32-byte base64url key),
and integer `retention_seconds` (60–86400). Keep the two tables
different from the existing player directory, authority and message tables.
Provision the distinct human operator Cognito app/scope, directory binding
and exact route operator permissions, plus the player's separate Submit
and history permissions. Startup never provisions or changes these grants.
Set TTL on the case table separately if needed, and do not rotate the key
while existing retries must reconcile.

The owned operator page is `/v1/control/world/reports/console`.
Use the dedicated operator application access token from an owned login;
the page holds it only in memory. Evidence is shown as text and accessed
only after the server commits a view audit. A case disposition is recorded
without mute, ban, or redaction. See [ADR-0026](../adr/ADR-0026-owned-world-report-review.md).

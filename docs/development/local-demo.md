# Run the local NexVox demo

This is the disposable development command, not a production host. It listens on literal loopback only, uses one explicitly allowed synthetic actor and channel, and loses its accepted message and outbox state when the process exits. Use Linux or macOS, the Go version in `go.mod`, Bash, and Python 3 for the fixture/probe. Do not expose this host through a tunnel, proxy, or port forward.

这是一次性的本地开发命令，不是生产主机。它只监听字面回环地址，仅允许一个明确授权的模拟主体和频道，退出时丢失内存中的接收及发件箱状态。使用 Linux 或 macOS、`go.mod` 指定的 Go 版本、Bash 和 Python 3。不要通过隧道、代理或端口转发公开此主机。

## Start, send, replay, stop

From the repository root, paste this Bash block. It builds the actual executable, lets the OS select the port, checks the same-key replay against that running process, sends SIGTERM, and removes only its scratch directory. The synthetic bearer stays in a mode-0600 file and the probe process; it is never printed or put in a command argument. The default bind is `127.0.0.1:0`; to exercise IPv6, run the same block with `NEXVOX_DEMO_BIND='[::1]:0'` exported.

在仓库根目录运行下方代码。它构建真实可执行文件、由系统分配端口、对运行中的进程核验同键重放，最后发送 SIGTERM 并仅清理自己的临时目录。模拟 Bearer 只保留在权限为 0600 的文件及探测进程中，不会输出或进入命令参数。

```bash
(
  set -euo pipefail
  umask 077
  work=$(mktemp -d)
  pid=
  cleanup() {
    if [[ -n "$pid" ]]; then
      kill -TERM "$pid" 2>/dev/null || true
      wait "$pid" || true
    fi
    rm -rf "$work"
  }
  trap cleanup EXIT

  go build -o "$work/nexvox-local" ./cmd/nexvox-local
  python3 - "$work/fixture.json" <<'PY'
import json, os, secrets, sys

fd = os.open(sys.argv[1], os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
with os.fdopen(fd, "w", encoding="utf-8") as fixture:
    json.dump({
        "syntheticBearer": "nexvox-local-test-" + secrets.token_urlsafe(32),
        "tenant": "demo-tenant", "world": "demo-world", "channel": "demo-chat",
        "actor": "demo-user", "allowSend": True, "allowSubscribe": True,
    }, fixture)
PY

  "$work/nexvox-local" --fixture "$work/fixture.json" \
    --bind "${NEXVOX_DEMO_BIND:-127.0.0.1:0}" >"$work/origin" 2>"$work/host.err" &
  pid=$!
  for _ in {1..100}; do
    [[ -s "$work/origin" ]] && break
    if ! kill -0 "$pid" 2>/dev/null; then
      wait "$pid" || true
      pid=
      cat "$work/host.err" >&2
      exit 1
    fi
    sleep 0.05
  done
  [[ -s "$work/origin" ]] || { printf '%s\n' 'Local host did not become ready.' >&2; exit 1; }

  python3 - "$work/fixture.json" "$work/origin" <<'PY'
import json, pathlib, sys
from urllib.error import URLError
from urllib.parse import urlsplit
from urllib.request import HTTPRedirectHandler, ProxyHandler, Request, build_opener

class NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, *_):
        return None

fixture = json.loads(pathlib.Path(sys.argv[1]).read_text(encoding="utf-8"))
origin = pathlib.Path(sys.argv[2]).read_text(encoding="utf-8").strip()
target = urlsplit(origin)
if (target.scheme != "http" or target.hostname not in {"127.0.0.1", "::1"}
        or not target.port or target.path or target.query or target.fragment
        or target.username is not None or target.password is not None):
    raise SystemExit("Refusing a nonliteral loopback origin.")

opener = build_opener(ProxyHandler({}), NoRedirect())
path = "/v1/tenants/demo-tenant/worlds/demo-world/channels/demo-chat/messages"
body = json.dumps({"body": "NexVox 本地验证"}, ensure_ascii=False).encode("utf-8")
headers = {
    "Authorization": "Bearer " + fixture["syntheticBearer"],
    "Idempotency-Key": "local-demo-replay",
    "Content-Type": "application/json",
}

def submit():
    with opener.open(Request(origin + path, data=body, headers=headers, method="POST"), timeout=3) as response:
        reply = json.loads(response.read(65537))
        if response.status != 202 or not reply.get("messageId") or reply.get("milestones") != ["DELIVERY_MILESTONE_ACCEPTED"]:
            raise SystemExit("Local host did not return an accepted-only receipt.")
        return reply["messageId"]

try:
    first = submit()
    replay = submit()
except (URLError, TimeoutError, ValueError):
    raise SystemExit("Local REST probe failed.") from None
if replay != first:
    raise SystemExit("Same-key replay changed the message ID.")
print(f"{origin}: accepted and replayed {first}")
PY

  kill -TERM "$pid"
  status=0
  wait "$pid" || status=$?
  pid=
  [[ "$status" -eq 0 ]]
  printf '%s\n' 'Local host stopped.'
)
```

Do not post the fixture or its bearer to chat, an issue, or a shell command. The accepted-only receipt is not a durability, broker-publication, or delivery acknowledgment.

请勿把测试文件或 Bearer 贴到聊天、Issue 或命令中。接收回执不代表持久化、消息代理发布或送达。

## What is verified and what is separate

- **On this command:** REST POST and Centrifuge WebSocket at `/connection/websocket`. The demo topic is `world:demo-tenant:demo-world:demo-chat`. The executable smoke uses the actual binary, verifies REST replay and a matching WebSocket publication, rejects nonliteral binds, proxy headers, and out-of-scope requests, and exercises signal shutdown. Run `go test -race -v ./internal/platform/devhost`; a runner without IPv6 loopback cannot prove IPv6. For a manual IPv6 REST check use the same recipe above and verify its printed origin starts with `http://[::1]:`. The exact recipe was exercised on Linux with Go 1.27.5 over both literal loopback families.
- **Not served by this command:** REST history, gRPC, admin APIs, live identity, durable stores, and hosted network or CORS behavior. The repository has separate [history composition tests](../../internal/app/historyroute/historyroute_test.go) and [gRPC application interop](../../tests/interop/grpc/README.md).
- **Separate client evidence:** the [three-SDK interop](../../tests/interop/rest/README.md) exercises Node Fetch/TypeScript, .NET HttpClient/C#, and native C++ against a real local Go host. That does not constitute actual browser execution, deployed CORS, Unity, or Unreal verification.

## One runtime command, explicit local mode

The same local composition (not a second chat core) can be reached with:

```sh
go build -mod=readonly -o "$work/nexvox" ./cmd/nexvox
"$work/nexvox" --mode local --fixture "$work/fixture.json" --bind 127.0.0.1:0
```

An omitted or unsupported mode exits without a listener. Standalone AWS and
GameLift modes are not enabled; local readiness does not attest to Cognito,
Valkey, DynamoDB, gRPC, public WSS or deployment.

### Optional Class A Trade channel

The owner-only local fixture can add one `trade` object with a separate
`managerBearer` (same synthetic format as the player token, but a different
value), a different `managerActor`, and `publicationsPerMinute` (1–1000).
Without this object no Trade HTTP routes are registered. Existing
`allowSend`/`allowSubscribe` still bound player admission.

The scoped service credential posts an `expectedRevision` to
`/v1/tenants/{tenantId}/worlds/{worldId}/trade-channels/{channelId}/create`
(0 for the first creation) or the sibling `/archive` (current revision).
The original player subscribes to `v1:tr:<tenant>:<world>:<channel>` and
posts `{"body":"..."}` to the sibling `/broadcasts` without an
`Idempotency-Key`. HTTP 200 `published` confirms the broker call, not delivery,
storage or safe replay. An unconfirmed publication must not be auto-retried.
Trade quota and subject authorization are separate from the legacy World
path. Archive stops fresh authorization, not work already admitted or a
socket already subscribed. This fixture does not exercise production
governance, shared definition storage, DynamoDB, Valkey or managed credentials.

### Optional Alliance membership admission

An owner-only fixture can also configure one initially empty Alliance group
through its `alliance` object: `writerBearer` (a distinct synthetic credential),
`serverId`, positive `writerEpoch`, `groupId`, and the player's trusted
`characterId`. The configured player must also have `allowSubscribe`. The
World/Trade/Alliance routes can share a display alias without sharing authority.
The writer is never derived from a player token or the Trade manager.

The game writer posts to
`/v1/tenants/{tenantId}/worlds/{worldId}/alliance-channels/{channelId}/membership`
with `commandId`, `definitionRevision` (1 for this fixture),
`expectedMembershipRevision` (initially 0), and an array of
`{characterId,present}` changes. Writer identity, group and epoch do not come
from the request body. Matching replay returns the original revision; changed
payload or stale revision is rejected. New player subscriptions use
`v1:al:<tenant>:<world>:<channel>` and read the current scoped membership.
Removal denies fresh subscriptions; it does not recall an existing socket.
The fixture has bounded current membership and command history; reaching a
capacity limit with a valid current mutation stops fresh Alliance admission
rather than losing a receipt or silently ignoring removal.

This is a single-process local authority only. No Alliance publish, history,
presence or recovery path is enabled, and no production identity or shared
membership store is implied.

### Optional direct World broadcasts

The owner-only fixture can add `"worldBroadcast": {"publicationsPerMinute": 1}`
(allowed range 1–1000, with player `allowSend`) to mount
`/v1/tenants/{tenantId}/worlds/{worldId}/channels/{channelId}/broadcasts`.
It uses the same verified World Publish policy and existing `world:` socket
topic. Send `{"body":"..."}` without an `Idempotency-Key`. As on the Trade
direct path, `published` only confirms the broker call, an unconfirmed
outcome should not be auto-retried, and there is no durable receipt.

This quota covers only the new direct endpoint. The original idempotent
`/messages` still returns its unchanged accepted-only receipt and does not
consume the new quota. Where both paths are explicitly in use, this is not
an aggregate World ingress limit. Trade's separate direct quota is unchanged.

### Optional Guild membership admission

The owner-only fixture can add a `guild` object with the same field shape as
`alliance`: its own distinct `writerBearer` and `serverId`, positive
`writerEpoch`, `groupId`, and the account's independently configured
`characterId`. The player needs `allowSubscribe`. These credentials and
state do not substitute for Alliance, Trade manager or player authority.

Use the same bounded revision-and-command request on
`/v1/tenants/{tenantId}/worlds/{worldId}/guild-channels/{channelId}/membership`.
The fresh-only topic is `v1:gu:<tenant>:<world>:<channel>`. The configured
group is limited to one world. Membership changes and replay receipts are
isolated from Alliance even at the same display alias; no legacy Guild
key is migrated. Removing a member denies fresh subscriptions, not existing
ones. No Guild publication, history, presence, recovery or production
identity/storage is enabled.

### Optional outgoing block settings

An owner-only fixture can add `ownBlocks` containing a distinct synthetic
`peerBearer` and a canonical `peerId` for the second account. It must not reuse
the player, Trade manager, Guild writer or Alliance writer identities or
credentials. Both configured accounts get only their own outgoing settings;
the settings-only credential is not an ordinary World/Trade player token.

GET `/v1/tenants/{tenantId}/settings/blocks` returns only currently blocked
outgoing peers and the caller's own edge revision, never incoming blocks,
combined relationship state or audit. POST to the same route with an exact
`Idempotency-Key` and `{peerId,blocked,expectedRevision}` changes the caller's
edge. Exact authorized replay returns its original revision without rewriting
a change. Scope, current generation, expiry and current caller ban are
checked by the same local owner before data, replay or mutation.

This feature is in-memory and lost on restart. It does not filter World or
Trade traffic, enable private messages/history, expose an admin ban route,
or establish managed authentication, persistence or production entitlement.

### Optional timed World-channel mute

An owner-only fixture with `allowSend` can add
`worldMute: {operatorBearer, operatorActor}` for its exact configured World route
and existing local account. The operator identity and bearer must be distinct from
the player, settings-only account, Trade manager, and Alliance and Guild writers.
The operator credential does not give World subscription or send access.

POST to
`/v1/tenants/{tenantId}/worlds/{worldId}/channels/{channelId}/moderation/mute`
with exactly one `Idempotency-Key` and
`{targetId,durationSeconds,expectedRevision}`. Use the configured local
`actor` (account subject) as `targetId`, not a character or GameLift ID. The
duration must be 1–3600 seconds. The reply contains the revision and UTC `mutedUntil`. The first
revision check uses 0; use the returned revision for a new command. Replaying
the same authorized command returns the original receipt without restarting
the timer. Zero does not clear a mute.

To end a mute early, POST to
`/v1/tenants/{tenantId}/worlds/{worldId}/channels/{channelId}/moderation/unmute`
with `{targetId,expectedRevision}` and one `Idempotency-Key` header. Use a new key
for the clear. The same scoped operator and local owner apply both operations.
An authorized clear records a new revision even if the mute already expired;
it does not assert that there was a current mute. Exact retries return their
original receipt without reapplying it. Submitting another action with the
same key conflicts.

While muted, a fresh send is rejected on both World `/broadcasts` and legacy
`/messages`, with their existing denial formats. The mute does not disconnect
subscribers, retract accepted messages, or affect other channels. The policy
and receipts are process-local and do not survive a restart. This fixture
does not enable production moderation.

### Optional Party and Raid fresh admission

The owner-only fixture may add `party`, `raid`, or both, each with the same
five fields as `guild`. Game writers are distinct from each other and from
the player, Trade manager, Guild/Alliance writers, privacy settings peer
and moderation operator. The exact backend assignment controls membership;
a client cannot choose its own character or supply a writer epoch.

Write a bounded membership delta to
`/v1/tenants/{tenantId}/worlds/{worldId}/party-channels/{channelId}/membership`
or the separate `raid-channels` counterpart. They use the revision and
`commandId` rules described above, but the scopes and replay receipts are
independent. The fresh-only native channels are
`v1:pa:<tenant>:<world>:<channel>` and `v1:ra:<tenant>:<world>:<channel>`.
The same display alias can exist in multiple kinds without conferring
any permissions between them.

Removing membership rejects new subscriptions to that group. It does
not disconnect existing subscriptions and does not enable Party or Raid
publishing, history, recovery, presence or production mode.

### Optional short Trade history

The existing opt-in Trade fixture can add
`"history":{"maxMessages":2,"ttlSeconds":10}`, with 1–32 messages and a
1–60 second TTL. A fixture with history must explicitly enable both send
and subscribe. Without `history`, no Trade history is retained and the
native History command remains denied.

Only the exact configured and currently active Trade channel has short
history. Use the official JSON or Protobuf client to read at most the
configured number of latest messages. Limit 0 returns position only.
Cursor and reverse requests are denied. The runtime checks current player
and active channel revision both before reading the bounded local broker
and before returning a result. Archive denies new history reads without
returning position or content. It cannot recall a response that has
already passed the final check. No prior World messages, recovery,
asynchronous archive, durable persistence, external broker, or managed
traffic is included.

### Optional Map and Proximity assignment

The owner-only fixture may add `map`, `proximity`, or both. Each has
`writerBearer`, `serverId`, `writerEpoch`, `characterId`, and a finite
`destinationIds` list. When both are present they use separate writers and the
same bound character. There is no default assignment. A caller cannot submit
coordinates, choose its own authority, or use the other writer's credential.

The game backend sends `{commandId,characterId,expectedRevision,destinationId}`
to `POST /v1/tenants/{tenantId}/worlds/{worldId}/map-assignment` or the
`proximity-assignment` counterpart. Use a configured destination ID to replace
the previous slot, or explicitly send `null` to clear it. Each slot has its own
revision (starting at 0); exact authorized retries return the original receipt
without moving the player again.

Fresh JSON or Protobuf subscriptions use
`v1:mp:<tenant>:<world>:<destination>` for Map and
`v1:px:<tenant>:<world>:<destination>` for Proximity. Moving Map A→B denies new
subscriptions to A and permits B; the separate Proximity assignment is
unchanged. Existing subscriptions are not disconnected, and publishing,
history, presence, recovery and production mode remain unchanged.

### Optional ordinary System announcements

The owner-only fixture can add
`system: {writerBearer,writerId,allowView,publicationsPerMinute}`. The writer's
credential and identity cannot be reused from player, membership, Trade,
moderation, privacy, or location roles. The writer does not get player access;
`allowView` separately allows the configured player to view this one channel.

Send only `{body}` to
`POST /v1/tenants/{tenantId}/worlds/{worldId}/system-channels/{channelId}/announcements`.
With viewing enabled, the official JSON and Protobuf clients may subscribe to
`v1:sy:<tenant>:<world>:<channel>`. The server emits a separate version 2
`system_announcement` with a verified service sender, exact route identity,
message ID and accepted timestamp. Sender fields are not accepted from the
request. A positive response confirms broker publication, not delivery; there
is no idempotent retry or persistence. This local mode does not enable GM or
important System notifications, history, replay, presence, or production.

### Optional native TLS on the literal local listener

Plain HTTP/WS remains the default. To exercise native HTTPS and WSS in the
same formal process, supply both owner-only absolute certificate and key
paths alongside the existing fixture:

```sh
nexvox --mode local --fixture /absolute/private/fixture.json \
  --bind 127.0.0.1:0 \
  --tls-cert /absolute/private/loopback-chain.pem \
  --tls-key /absolute/private/loopback-key.pem
```

Use a current TLS server certificate with an IP subject alternative name
for the exact bound literal address, either `127.0.0.1` or `::1`. The
certificate chain and matching key must be distinct regular files owned
by the caller, mode 0400 or 0600. A partial, repeated, invalid, expired
or mismatched pair is rejected before binding. There is no ambient
certificate discovery, proxy, second listener, or fallback to plaintext.

The formal process announces one `https://...` URL on its original
readiness line after validation. The same listener uses TLS 1.3 with
HTTP/1.1; its WebSocket endpoint is `wss://.../connection/websocket`. The
client must verify the certificate using its own explicitly trusted test
CA. Do not change the operating system trust store or disable certificate
verification for this test. TLS does not replace the existing local
synthetic bearer and scope checks. This does not enable production TLS,
certificate rotation, public listeners, or a managed cloud profile.

### Optional sensitive-term rejection

Set `"sensitiveTerms": ["local-example-marker"]` in the owner-only local fixture
to reject literal, case-sensitive substrings before accepting legacy `/messages`
or publishing direct World, Trade, and ordinary System messages. Omit the field
to leave behavior unchanged. A configured list must have 1–32 distinct
nonblank terms of at most 128 UTF-8 bytes each, within the existing fixture-size
limit. Matching does not normalize Unicode, ignore case, replace text, or claim
resistance to obfuscation. Do not put real secrets in the term list.

Rejection uses the existing generic result: 403 for legacy sends and concealed
404 for direct publication. It returns no receipt and does not reserve a legacy
idempotency key; a separately submitted corrected body can use that key. This
does not review previously accepted messages or implement private-message or GM
moderation. Terms and message bodies are not diagnostic fields.

### Optional legacy World acceptance quota / 可选旧版世界消息接收配额

The owner-only fixture may set `"legacyWorldAcceptance": {"maxMessages": 4,
"windowSeconds": 10}` for its existing exact actor and World room.
`maxMessages` is 1–256; `windowSeconds` is a whole number from 1–60.
Optionally set `maxAcceptedBytes` in that same object to cap the original
UTF-8 body bytes of newly accepted legacy sends in the same window. It must
be an integer at least as large as configured `maxTextBytes` (16,384 bytes
if omitted) and no larger than 4,194,304. For example, with
`"maxTextBytes":14` and `"maxAcceptedBytes":18`, a 12-byte acceptance leaves
six bytes until the window resets. The earlier per-message policy rejects an
oversized body rather than suggesting a retry that can never succeed.
Omit `maxAcceptedBytes` to retain message-only budgeting. These are
process-local limits, not cross-node rate guarantees.
The local window starts on its first new acceptance and resets on process
restart. Omission preserves historical behavior. Direct World, Trade, and
System retain their own independent budgets.

Authorization and moderation still apply to each request. An authorized exact
retry returns its original receipt without charging another slot; a changed
request under the same key remains a conflict. A new otherwise-valid send
over quota returns `429` with a positive whole-second `Retry-After`. Retry
the same logical key and payload if needed. This scope is not an inbound
request limiter, semantic duplicate filter, or cross-node quota.

属主专用夹具可配置此配额，仅限制已有确切主体与频道的旧版世界消息接口。
配额只统计新接收，进程重启后重置；不影响直接世界发布、交易或系统公告。
获准的相同重放仍返回原回执，冲突仍拒绝。超额的新请求返回 `429` 与正整数秒
`Retry-After`。这不是入站请求限流、正文重复判定或跨节点配额。

### Read the current local player's Map and Proximity destinations

With either Map or Proximity enabled in the owner fixture, the same local
player bearer used for subscriptions can call
`GET /v1/tenants/{tenantId}/worlds/{worldId}/location-assignments`.
Neither writer bearer can read this endpoint. It takes no target, query, body,
or idempotency header and returns only the two current slot snapshots with
`Cache-Control: private, no-store`. Each has `state`, `revision`, and
`destinationId`. A disabled or never assigned slot has revision zero; a
cleared slot has its positive current revision. Only an assigned slot has a
destination ID. No position, character, writer, candidate routes, or history
is returned.

Use the result to choose a fresh subscription after reconnect, not as proof of
authorization. A later game update can deny the route returned by an earlier
read. This endpoint adds no publishing or active socket eviction.

### Optional negotiated Trade sender provenance

Set `"provenanceV2": true` inside the local fixture's `trade` object to enable
application payload v2 on that exact typed Trade route only. The reply selects
the application frame version, not a transport version. The Centrifuge
transport and topic stay unchanged. Subscribers must send the exact native
subscription data `{"protocol_version":2}` and require that same data in the
successful subscription reply before interpreting frames as v2. Otherwise the
configured v2 route denies fresh subscriptions. Omit the flag to keep the
previous application frame and legacy subscribe-data handling.

Version two adds the authenticated local account as `sender_id`, the fixed
`sender_kind: "player"` and `message_type: "player_chat"`, and exact tenant,
world, Trade kind, and channel. The account is not an asserted character;
the frame has no client-supplied sender, character, or display name.
There is one publication on the exact route, not a v1 mirror. The profile
requires local send and subscribe permission and cannot be combined with
Trade history, recovery, or a shared broker. A first-connection native recovery
request cannot bypass the offer or recover frames; a valid offer still permits
only fresh subscription. The existing HTTP publish
receipt is unchanged and does not imply persistence or peer delivery.

### Optional World acceptance history

Set the owner-only fixture field `"allowWorldHistory": true` to opt the verified
local player into history for the fixture's exact World route. Neither
permission to publish nor permission to subscribe implies this grant. The
formal command exposes GET on the same canonical `/messages` path as legacy
POST. Requests are reauthorized on every page. Use `pageSize` (default 20,
maximum 32) and, when returned, the exact opaque `nextPageToken` as
`pageToken` on the next request with the same page size. The token expires
after one minute, is bound to the actor and route, and never grants access.
Responses from mounted history are private and not cached.

This local profile also accepts optional inclusive `from` and `through`
filters on accepted time, using canonical UTC RFC3339 with `Z` and optional
fractional seconds (up to nine digits, no trailing zero). For example,
`from=2026-01-01T00:00:00Z&through=2026-01-02T00:00:00Z`. Repeat the same
filters on every continuation; changing or omitting a bound invalidates its
token. A reversed range is invalid. A future upper bound is capped at the first
page's server time; a range entirely in the future is empty. Ordering stays
timestamp then message ID, descending. Filtering still conceals hidden rows.
With neither bound, the existing local GET behavior is unchanged. These
query options are not part of the public REST v1 or gRPC contract.

The page contains accepted legacy messages, even if not broker-published.
Direct World and Trade publications and System announcements never enter this
history. Data and cursors do not survive a process restart. This is not a
read marker, delivery receipt, replay guarantee or persistent history service.

### Optional UTF-8 message body limit

Set `"maxTextBytes": 512` in the owner-only formal local fixture to lower the
allowed text body size on legacy `/messages`, direct World, Trade, and ordinary
System sends. The value is an integer from 1 to 16384; omission preserves the
existing behavior. This counts the original UTF-8 body bytes, not Unicode
characters, JSON escapes, the WebSocket envelope, or a send rate. Any existing
validation, encoded size limit, authorization or rate limit still applies.

An over-limit body is treated as a content-policy rejection, just like the
existing literal filter (403 on legacy, concealed 404 on direct publication).
It does not get a receipt, publish a frame, or reserve a legacy idempotency
key. Rejection diagnostics do not include the message body.

### Optional World history bookmark

Set `"allowWorldBookmark": true` alongside `"allowWorldHistory": true`.
GET the canonical `/messages/bookmark` path for a private position on the
fixture's exact World route. PUT `{"messageId":"…"}` to advance to a known
accepted legacy message. The response is `{"bookmark":null}` or a bookmark
with only `messageId` and `acceptedAt`. Older or equal eligible targets
never rewind the marker. Unknown, foreign and broker-only direct messages
do not qualify. Neither a pagination cursor nor idempotency key is accepted.

This opt-in local bookmark resets on restart. It is not a read or delivery
receipt, unread count, or cross-device state.

### Optional dedicated World history reader

With both World history and bookmark enabled and a publishing player
configured, set `"worldHistoryViewer": {"bearer":"…","actor":"…"}` to
replace the publishing player's history/bookmark access with one independently
authenticated reader. Its owner-only synthetic bearer and actor must be
distinct from all other roles. This credential never admits sends, realtime,
settings, moderation, Trade or System operations.

Only this dedicated profile also mounts GET `/messages/bookmark/summary`.
It returns `newAcceptedSinceBookmark` (maximum 32) and `hasMore`, with
`Cache-Control: private, no-store`. The count orders accepted legacy World
records after the saved position, never consults bodies or broker state, and
scans at most the 256-record process-local acceptance owner. It resets on
restart. This is not proof of unread, read, delivery, or durable state.

### Optional hide from future World history

Set `"allowWorldHistoryHide": true` only with the dedicated history-viewer
profile enabled. The primary verified author can PUT
`{"messageId":"…","expectedRevision":0}` to the exact route's
`/messages/history-hide` path. The operation requires a known own legacy
message whose broker publication has been acknowledged. Pending, leased,
or exhausted work is not modified. The same exact command returns
`{"revision":1}` again without changing acceptance or scheduling a new job.

Future history snapshots and continuations omit the hidden record; a bookmark
pointing at it is shown as null without rewinding its internal position.
Counts ignore hidden records. Already-read data, snapshots taken before
the hide, and broker frames already sent cannot be recalled. The stored body
and original acceptance remain unchanged. This local-only feature is not
message editing, durable deletion, or proof of delivery.

### Optional commit-ordered World bookmark

The owner-only fixture can select `"worldBookmarkOrder":"commit"` when World
history, World bookmark, and a dedicated history viewer are configured. Leave
the field absent for the default accepted timestamp and message-ID order.

The existing GET/PUT bookmark paths and summary shape are unchanged. In this
profile they compare newly committed, visible legacy World acceptances on that
one exact route by commit order, including an older-timestamped acceptance that
commits later. A hidden bookmark still returns null without losing its internal
cutoff. History GET pages and continuation tokens still use timestamp and
message-ID order. Do not infer that a later commit also appears later on those
pages. No conversion from an older bookmark is performed, and process restart
resets the position. This is not durable unread, delivery, or read tracking.

### Optional author correction overlay

Set `"allowWorldHistoryEdit":true` in the owner-only fixture with World
history, bookmark, and a dedicated history viewer. The primary author can
`PUT /messages/history-edit` on the canonical World route with
`{"messageId":"…","expectedRevision":0,"body":"…"}`, receiving
`{"revision":1}`. The dedicated viewer, not the author, can
`GET /messages/history-edit?messageId=…`. The result is
`{"revision":0,"body":null}` for a visible settled message with no correction,
or the latest replacement body and its revision. Both responses are no-store.

Only exact settled original records are eligible; absent, foreign, and hidden
records are concealed. Existing World publish permission (including timed mute),
text size, and literal-term checks still apply.
The replacement is bounded to 4,096 decoded UTF-8 bytes, within the existing
16 KiB JSON request cap. Use the returned revision to make another correction
(up to 256 per record). An exact repeat of the latest correction can replay its
revision, but stale corrections never replace newer ones. There is no
Idempotency-Key on this route.

Standard history continues returning the immutable original body; clients
choose whether to display a correction by exact message ID. Original receipts,
bookmarks, and previously published frames are unchanged. There is no edit
broadcast, recall, moderation edit, erasure, or durability; restarting the
local host discards the overlay.

### Optional native operation budgets / 可选原生操作配额

For an owned local fixture, optionally configure
`"realtimeOperationBudget": {"subscribe":{"rate":16,"intervalMs":1000},
"tradeHistory":{"rate":4,"intervalMs":1000}}`. Each key is optional, but at
least one must be selected. Rate is 1–128 and interval is 100–60000 whole
milliseconds. An enabled Trade History bucket requires the existing exact
Trade short-history option; it does not enable history itself.

The per-connection buckets start full and refill continuously at rate per
interval. Only an otherwise authorized native callback consumes a token,
before subscription registration or a provider history read. An exhausted
bucket returns native temporary code `111`; existing subscriptions stay
open. The limit does not protect authentication or authorization callbacks.
No grant, retained recovery, default behavior, protected session behavior,
or HTTP send quota changes. Not a total-command, global, namespace, user,
or deployed ingress limit.

可在属主专用本地夹具中显式配置订阅与交易历史两个独立额度；仅在既有授权
通过后、注册订阅或读取历史前计数。令牌按配置连续补充，超出返回原生临时错误
`111`，不主动关闭现有连接。此配置不启用历史、恢复或任何授权，不限制鉴权
本身或 HTTP 发送，也不是全命令、全局、命名空间、逐用户或部署入口限流。

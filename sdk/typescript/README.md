# NexVox REST v1 TypeScript client

Compile `client.mts` as a browser ES module using `tsconfig.json`. The client uses standard Fetch, no runtime dependencies, and no cookie credentials. Use an HTTPS origin except for local loopback testing. Supply an application-managed bearer token; token issuance and refresh are outside this client.

使用 `tsconfig.json` 将 `client.mts` 编译为浏览器 ES 模块。客户端使用标准 Fetch，无运行时依赖，不使用 Cookie 凭据。除本地回环测试外，请使用 HTTPS。调用方提供访问令牌；签发与刷新不属于此客户端职责。

```ts
const nx = new NexVoxRestClient({
  origin: location.origin,
  bearerToken: (signal) => getActiveBearer(signal),
});
const channel = {tenantId: "tenant-a", worldId: "world-a", channelId: "general"};
const receipt = await nx.sendMessage(channel, "Hello", crypto.randomUUID(), signal);
const page = await nx.listMessages(channel, {pageSize: 20, signal});
```

The client never retries automatically. Reuse an idempotency key only to replay the unchanged request. A 404 does not disclose whether a channel exists. Cross-origin use needs separately configured server CORS; this source does not enable it.

客户端不会自动重试。仅重放未修改的请求可以复用幂等键。404 不公开频道是否存在。跨域部署需另行配置服务端 CORS，本项目源文件不会启用该功能。

Use the installed Node 24.24.0 executable and an absolute path to the
trusted TypeScript 5.8.3 JavaScript compiler. Run this native entry point
from the repository root on Windows, Linux, or macOS:

```text
node sdk/typescript/verify.mjs --tsc "<absolute path to typescript/bin/tsc>"
```

The prior `TSC_JS` environment option is also supported; do not combine it
with `--tsc`. The verifier calls Node directly for strict compilation and
the existing native Node loopback/fault tests, uses bounded private scratch,
and does not install dependencies. CI verifies the published archive digests
before invoking it. No browser sign-in, production server, deployed CORS, or
Unity/Unreal engine is exercised.

使用已安装的 Node 24.24.0 和可信 TypeScript 5.8.3 JavaScript 编译器的绝对路径，
可在 Windows、Linux 或 macOS 的仓库根目录直接执行上述命令。
仍支持旧的 `TSC_JS` 环境变量，请不要与 `--tsc` 同时指定。
验证直接调用 Node，执行严格编译、原有回环和故障测试；临时目录受限，
且不会安装依赖。CI 在运行前核验官方发行包摘要。
这些测试不涵盖浏览器登录、生产服务、部署后的 CORS 或 Unity/Unreal 引擎。


## Own chat connections

Use a protected application session to call `listSelfConnections({pageSize, after})`.
Each result describes a chat connection with an opaque reference and
server-observed UTC start time, not a device identifier or gameplay login.
`selfReferenceFromConnectData(decodedData)` reads the optional
`selfConnectionRef` provided in the native protected Connect reply, so the
UI can identify the current connection. Old or unmounted profiles may omit it.
A partial result has no cursor; refresh later rather than treating an empty
result as offline. A normal cursor is not a stable fleet snapshot.

`disconnectSelfConnection(reference)` sends one body-free targeted request.
Success means accepted, not confirmed socket closure and not token revocation.
Observe a native close or a subsequent inventory response. A temporary error
can have an unknown result, so do not turn it into a different target or an
automatic bulk operation. Certified engine support is separate from this
TypeScript transport contract.

### Private conversations

On a runtime explicitly configured with the private inbox, exchange a Cognito **access token** via
`exchangePrivateSession(characterId, provider)`. Store the resulting short-lived session separately
from any World session; supply it through `privateBearerToken`. Then use
`sendPrivateMessage(peer, retryKey, body)`, `listPrivateConversations(limit, after)`,
`readPrivateHistory(conversationId, limit)`, and `acknowledgePrivateMessage(conversationId, messageId, ordinal)`.
Read ordinals are decimal strings. Preserve them as strings; a JavaScript number may lose precision.
The inbox index is eventually consistent and only covers indexed activity from `indexedSince`.
Refresh the first page for newer activity, use continuations with the original session, and
deduplicate by conversation ID. A visible unread flag is not an unread count or a delivery receipt.

运行时须显式启用私信收件箱。用 Cognito 访问令牌交换短期私信会话，并与世界频道凭证分开保存。
序号保留十进制字符串，避免 JavaScript 数字精度损失。收件箱索引是最终一致的；刷新第一页
可查询新活动，游标仅限原会话使用，按会话 ID 去重。未读标记不是未读计数或投递回执。

### Timed player events

With a protected player session, call `listTimedEvents()` for a bounded active-event window,
or `getTimedEvent(eventId)` for authorized direct discovery. Subscribe to the returned
`topic` using the normal native realtime client; it is not a grant and it may expire.
Use `sendTimedEventMessage(eventId, body)` once. An unconfirmed ephemeral send is not
automatically replayed. Do not put a game-service workload credential in a player client.

持有受保护玩家会话后，可用 `listTimedEvents()` 查询有界活动窗口，或按活动 ID 查询。
用原生实时客户端订阅返回的 `topic`；它不代表权限，并可能到期。消息仅提交一次，
未知发布结果不会自动重放。玩家端不得保存游戏服务凭据。

Use `listTimedEventMemberStatuses(eventId, accounts)` with up to eight known,
unique roster accounts. Omitted rows are not observations. `connected` means
an observed protected chat connection, not game login. `recent` means an observed
confirmed event chat action. An `unknown` result must not render as offline.

用 `listTimedEventMemberStatuses(eventId, accounts)` 查询最多八个已知且不重复的名册账户。
省略记录不构成观测。连接只代表受保护聊天连接，不代表登录游戏；近期活动只表示
观测到获确认的活动聊天。未知不得显示为离线。

### Protected World replies

In the explicitly enabled owned World profile, call
`sendWorldReply(route, body, originalId, idempotencyKey)`. Keep the same
key, body, and original ID on an explicit retry. Use
`decodeWorldPublication(data)` with a native Centrifuge World callback;
it indicates `reply` but does not expose the original. Then
`getWorldReplyContext(replyMessageId)` uses the current protected
session to resolve the original. Do not put the original ID in that
request, reuse a quote after revocation, or treat a concealed 404
as proof the target did not exist.

### Report review

A player who explicitly consents to case review can call
`submitWorldReport(messageId, reason, true, idempotencyKey)` with the
protected player token. Only the owned report profile serves these routes.
Supply a dedicated `operatorBearerToken` callback, separate from the player
and private token callbacks, for `listWorldReports`,
`getWorldReportEvidence` and `resolveWorldReport`. The SDK never falls
back to player credentials for operator requests. A case disposition is
not an applied gameplay sanction.

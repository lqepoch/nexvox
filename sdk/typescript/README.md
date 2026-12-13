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

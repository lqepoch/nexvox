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

`./verify.sh` runs the strict compile and synthetic Node loopback/fault tests. Verified with Node 24.24.0 and TypeScript 5.8.3. Set `TSC_JS` to a preinstalled `typescript/bin/tsc` if it is not on PATH. No real browser sign-in, production server, or deployed CORS behavior is covered by these tests.

`./verify.sh` 执行严格编译以及 Node 模拟回环和故障测试。验证版本为 Node 24.24.0 和 TypeScript 5.8.3；如果 PATH 无编译器，可设置 `TSC_JS` 指向已安装的 `typescript/bin/tsc`。测试不涵盖真实浏览器登录、生产服务或部署后的 CORS。

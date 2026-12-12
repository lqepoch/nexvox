# C# NexVox REST v1 client

This project is a .NET 10 REST client, using stock HttpClient and System.Text.Json with no NuGet dependencies. Supply an HTTPS origin and application-managed access credential. HTTP is only accepted for local loopback. The default handler neither follows redirects nor sends cookies. A custom handler must preserve those properties.

本项目是 .NET 10 REST 客户端，使用 HttpClient 和 System.Text.Json，不依赖 NuGet 包。调用方提供 HTTPS 源站和访问凭据，仅本地回环允许 HTTP。默认处理器不跟随重定向，也不发送 Cookie；自定义处理器必须保留这些约束。

```csharp
using var client = new NexVox.Rest.RestClient(apiOrigin, GetBearerAsync);
var route = new NexVox.Rest.ChannelRoute("tenant-a", "world-a", "general");
var receipt = await client.SendMessageAsync(route, "Hello", Guid.NewGuid().ToString("N"), cancellationToken);
var page = await client.ListMessagesAsync(route, pageSize: 20, cancellationToken: cancellationToken);
```

There is no automatic request replay. Reuse an idempotency key only for the same canonical send request. An accepted receipt does not imply any later event. A 404 does not disclose whether the resource exists.

客户端不自动重试。仅在重放同一规范化发送请求时复用幂等键。接收回执不代表后续投递事件已经发生。404 不公开资源是否存在。

From `sdk/csharp`, use .NET SDK 10.0.405 and run the native smoke project
on Windows, Linux or macOS. Replace the artifact path with an absolute
directory in your private scratch workspace:

```text
dotnet run --project tests/NexVox.Rest.Smoke.csproj --configuration Release --no-launch-profile --disable-build-servers --artifacts-path "<private scratch directory>" -p:EnableSourceLink=false
```

The scoped SDK pin does not roll forward. Both projects restore against the
checked-in configuration, which has no package feeds. For an isolated
validation run, use a clean environment without service credentials, a
private `DOTNET_CLI_HOME` and `NUGET_PACKAGES`, and set
`DOTNET_CLI_WORKLOAD_UPDATE_NOTIFY_DISABLE` and
`DOTNET_CLI_TELEMETRY_OPTOUT` to `1`. The caller owns local scratch cleanup.
CI provides these boundaries and checks the official SDK archive digest.
The unchanged smoke exercises real loopback Kestrel and invalid-input/fault
cases, not Unity engine runtime, packaging or deployed authentication.

在 `sdk/csharp` 目录使用固定的 .NET SDK 10.0.405 执行上述命令，适用于
Windows、Linux 或 macOS。产物目录替换为私有临时目录的绝对路径。
两个项目均使用无软件源的仓库配置进行还原。隔离运行时使用不含服务凭据的
干净环境及私有 CLI 主目录和包目录，关闭工作负载更新和遥测；由调用方清理
本地临时目录。CI 核验官方发行包摘要。测试保留真实 Kestrel 回环及无效输入、
故障检查，不覆盖 Unity 引擎运行、打包或部署后的身份验证。

## Opt-in local World tools

`LocalWorldHistoryTools` is a separate, literal-loopback-only client for an
already enabled local World profile. It does not change or discover REST v1
capabilities. Supply that profile's authorized reader credential:

```csharp
using var local = new NexVox.Rest.LocalWorldHistoryTools("http://127.0.0.1:8100", GetBearerAsync);
var bookmark = await local.GetBookmarkAsync(route, cancellationToken);
var saved = await local.AdvanceBookmarkAsync(route, acceptedMessageId, cancellationToken);
var count = await local.GetSummaryAsync(route, cancellationToken);
```

The bookmark is nullable and volatile, and the summary counts accepted records
after the saved position rather than unread or delivered messages. The summary
requires the dedicated reader profile. The server owner can select
`"worldBookmarkOrder":"commit"` to compare exact-route acceptances by commit
order rather than the default timestamp and ID order. No client option changes
this profile; history pages still use timestamp and ID order. Normal TLS
verification remains on for
HTTPS; no redirect, proxy, or cookies are used. See the
[actual formal local .NET probe](../../tests/interop/csharp-world-history/README.md).
This does not verify Unity or Vivox runtime compatibility.


For a host that explicitly enables the local author-correction overlay, use
`GetCorrectionAsync(route, messageId)` from a history-viewer instance and
`ReplaceCorrectionAsync(route, messageId, expectedRevision, body)` from a
separate author instance. Each uses only the credential configured for that
instance. A settled message with no correction returns revision zero and null
body. The host validates scope, roles, visibility, and policy; expected revision
zero starts a correction. Standard history keeps the original accepted body.
Corrections are volatile and never recall or republish a message. No automatic
mutation retry, and no Unity runtime claim.

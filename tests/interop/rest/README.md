# Cross-SDK REST send and history interoperability

This local-only scenario uses the real Go `internal/app/localchat` HTTP send handler, policy gate, memory outbox, dispatcher, and Centrifuge WebSocket subscriber on IPv4 loopback. It compiles the three repository SDKs and runs their clients concurrently. Each sends the same request and replay key twice, checks that a changed payload conflicts, checks that a denied actor cannot replay, and verifies the concealed cross-tenant response. All three must report the same immutable ID. The Go host verifies one dispatch claim, matching WebSocket publication, and no remaining dispatch work.

本地场景在 IPv4 回环使用真实 Go `internal/app/localchat` 的 HTTP 发送处理器、权限关口、内存事务发件箱、调度器和 Centrifuge WebSocket 订阅。脚本编译并并发运行仓库内三种 SDK。每种客户端对相同请求及幂等键发送两次，校验修改正文时冲突、被拒绝主体无法重放，以及跨租户访问仍返回隐藏结果。三个客户端必须返回同一不可变标识。Go 宿主校验调度只认领一条记录、WebSocket 发布内容一致，且没有剩余调度任务。

On the same loopback HTTP host, each shipped SDK also reads two seeded, truly accepted messages through the real Go history composition. With a one-record page, each preserves exact IDs, Unicode bodies, and nanosecond timestamp strings, follows the opaque continuation to the terminal page, and confirms that a restricted actor cannot use the continuation. The seeded history repository is independent of the send/dispatch scenario; this is not evidence that the send handler is wired to durable history.

在同一个回环 HTTP 宿主上，三种 SDK 都通过真实 Go 历史记录组合查询两条预置且实际已接收的消息。每页一条，校验标识、Unicode 正文、纳秒时间戳和不透明续页游标，并确认受限主体不能使用该游标。预置历史仓库独立于发送和分发场景，不证明发送处理器与持久化历史记录已接通。

Separate synthetic shared routes make the real history authority unavailable.
Each SDK must surface the sanitized typed 503 `unavailable` /
`retry_with_backoff`, without exposing the private diagnostic or retrying on
its own. The Go host checks exactly one authority call on each SDK’s assigned route.

独立的合成共享路由使真实历史记录策略返回不可用。三种 SDK 均须返回脱敏后的
503 `unavailable` 和 `retry_with_backoff`，不得暴露私有诊断或自动重试。
Go 宿主按 SDK 路由核对，确保每个客户端只调用一次策略。

From the repository root run `go run ./tools/local-test rest-interop`. Install the repository-pinned Go 1.27.5, Node 24.24.0, TypeScript 5.8.3 and .NET 10.0.405, a GNU-compatible C++20 compiler, and pkg-config/libcurl 7.85.0 or later. Set absolute `TSC_JS` and `NLOHMANN_INCLUDE` paths; the nlohmann/json 3.12.0 single header is checksum-verified. `GO`, `NODE`, `DOTNET`, `CXX`, and `PKG_CONFIG` may select installed binaries. Use an operator-controlled temporary directory. This verifies TypeScript through Node Fetch, not a browser. It does not verify durable history, gRPC, production authentication, CORS, Unity, or Unreal. The fixture has no cloud access.

从仓库根目录执行 `go run ./tools/local-test rest-interop`。使用固定版本的 Go、Node、TypeScript 和 .NET，以及兼容 GNU 的 C++20 编译器和 pkg-config/libcurl；通过绝对路径提供 TypeScript 和经校验的 nlohmann/json 头文件。临时目录须由操作者控制。TypeScript 使用 Node Fetch 测试，不代表浏览器实测；不验证持久化历史记录、gRPC、生产鉴权、CORS、Unity 或 Unreal，也不会访问云端。

The stock client processes must emit exactly the same one-line synthetic `interop-NNNN` receipt marker (printed by the fixture) on stdout and nothing on stderr, including during the expected error cases. Captured client streams are withheld on failure. This checks the unconfigured SDKs under this fixture, not arbitrary host instrumentation or future opt-in diagnostics.

默认客户端进程的 stdout 只能输出由测试程序打印的一行相同合成回执标记 `interop-NNNN`，stderr 必须为空，预期错误场景也一样。失败时不回显捕获的客户端输出。此检查不涵盖宿主自定义诊断或未来显式启用的日志。

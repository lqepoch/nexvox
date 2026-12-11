# Cross-SDK REST send interoperability

This local-only scenario uses the real Go `internal/app/localchat` HTTP send handler, policy gate, memory outbox, dispatcher, and Centrifuge WebSocket subscriber on IPv4 loopback. It compiles the three repository SDKs and runs their clients concurrently. Each sends the same request and replay key twice, checks that a changed payload conflicts, checks that a denied actor cannot replay, and verifies the concealed cross-tenant response. All three must report the same immutable ID. The Go host verifies one dispatch claim, matching WebSocket publication, and no remaining dispatch work.

本地场景在 IPv4 回环使用真实 Go `internal/app/localchat` 的 HTTP 发送处理器、权限关口、内存事务发件箱、调度器和 Centrifuge WebSocket 订阅。脚本编译并并发运行仓库内三种 SDK。每种客户端对相同请求及幂等键发送两次，校验修改正文时冲突、被拒绝主体无法重放，以及跨租户访问仍返回隐藏结果。三个客户端必须返回同一不可变标识。Go 宿主校验调度只认领一条记录、WebSocket 发布内容一致，且没有剩余调度任务。

Run `./verify.sh` with project Go, Node/TypeScript, .NET 10 SDK, C++20, pkg-config/libcurl, nlohmann/json 3.12.0, and the SDK sources in the checkout. Set `GO`, `NODE`, `TSC_JS`, `DOTNET`, `CXX`, or `NLOHMANN_INCLUDE` for local tool paths. This verifies TypeScript through Node Fetch, not a browser. It does not verify HTTP history against the Go composition, gRPC, production authentication, CORS, Unity, or Unreal. The fixture has no cloud access.

在工作区包含相关 SDK 源码后，使用项目 Go、Node/TypeScript、.NET 10 SDK、C++20、pkg-config/libcurl 及 nlohmann/json 3.12.0 执行 `./verify.sh`。可通过 `GO`、`NODE`、`TSC_JS`、`DOTNET`、`CXX` 或 `NLOHMANN_INCLUDE` 指定本地工具。TypeScript 使用 Node Fetch 测试，不代表浏览器实测；不验证 Go 组合的 HTTP 历史记录、gRPC、生产鉴权、CORS、Unity 或 Unreal，也不会访问云端。

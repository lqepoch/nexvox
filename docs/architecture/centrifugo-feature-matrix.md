# Centrifuge / Centrifugo OSS / PRO 功能对标（#235）

审计快照：2026-12-13，NexVox [`9c50c9c3`](https://github.com/lqepoch/nexvox/commit/9c50c9c351fe18973715bce66db2e211421b2c6a501f17587c7864be0e914e92)（#403）。结论：NexVox 已复用大量库能力，部分只存在于所固定的模块、没有开启。对标条目数是覆盖量，不是交付量。下列已追踪的本地恢复证据更新至合并的 [#414](https://github.com/lqepoch/nexvox/pull/414)，新增的自有二进制快照入口单列 E12，自有共享位置选项单列 E13；其余行保持原审计范围。此快照不把未合并 PR、已知配置开关、其他产品的性能或本地 AWS 模拟器当作生产验收。

## 范围和版本

- Centrifuge 上游开源 HEAD [`b900d7f`](https://github.com/centrifugal/centrifuge/tree/b900d7f8f0b3d1dc67a15446c23fa023ae62ac9d)，最新核对发行 `v0.40.1`，也是 NexVox 的 [Go pin](../../go.mod)。[MIT 条款](https://github.com/centrifugal/centrifuge/blob/b900d7f8f0b3d1dc67a15446c23fa023ae62ac9d/LICENSE)。矩阵的“原生”提到的可开能力以 **`v0.40.1`** 源码为准，不以开发分支代替。
- Centrifugo OSS 上游开源 HEAD [`2fb69a2`](https://github.com/centrifugal/centrifugo/tree/2fb69a20f5830c80c7e7c1f3de5c2bcf45077f91)，最新核对发行 `v6.10.5`。[Apache-2.0 条款](https://github.com/centrifugal/centrifugo/blob/2fb69a20f5830c80c7e7c1f3de5c2bcf45077f91/LICENSE)。核对其 `internal/{config,client,pubsub,controllers,consuming,apiproto,admin,metrics}` 的模块归属以及 [确切 API Proto/服务声明](https://github.com/centrifugal/centrifugo/blob/2fb69a20f5830c80c7e7c1f3de5c2bcf45077f91/internal/apiproto/api.proto)；声明里同时出现 PRO 方法，不能据此声称 OSS 可以执行。API 表覆盖这份 Proto 中的全部 40 个 RPC，按官方产品文档分 edition。
- 公开能力主索引：[OSS/PRO 官方比较](https://centrifugal.dev/components/ComparisonTable)、[OSS 功能](https://centrifugal.dev/docs/getting-started/highlights)、[传输](https://centrifugal.dev/docs/transports/overview)、[后端引擎](https://centrifugal.dev/docs/server/engines)、[消费者](https://centrifugal.dev/docs/server/consumers)、[配置](https://centrifugal.dev/docs/server/configuration)、[OSS Server API](https://centrifugal.dev/docs/server/server_api)、[PRO 公共目录](https://centrifugal.dev/docs/pro/overview)。专题：[History/Recovery](https://centrifugal.dev/docs/server/history_and_recovery)、[Map](https://centrifugal.dev/docs/server/map_subscriptions)、[PRO Scalability（Singleflight、Shared Position、Gap Repair、分片）](https://centrifugal.dev/docs/pro/scalability)、[PRO 性能](https://centrifugal.dev/docs/pro/performance)、[PRO 限流](https://centrifugal.dev/docs/pro/rate_limiting)、[PRO API 鉴权](https://centrifugal.dev/docs/pro/server_api_enhancements)、[PRO 撤销](https://centrifugal.dev/docs/pro/access_revoke)、[PRO 运维指标](https://centrifugal.dev/docs/pro/observability_enhancements)。每一类连接方式、引擎、管理面和 PRO 扩展都有行；同一能力的产品行为与 RPC 入口分别列出，配置参数不逐项视为独立功能。尚未发布的能力不计入实现。
- 上游 OSS 代码依法可重用，但采纳时必须记录文件、确切版本、版权与许可证，保存适用的 `LICENSE`、`NOTICE` 和修改声明，并检查传递依赖；本次只审计，没有引入上游代码。NexVox 许可的发布前置检查见 [依赖许可证](../release/dependency-licenses.md)；仓库没有顶层许可不代表已授权重分发。PRO 只读公开功能行为，不复制闭源，不破解许可、不依赖收费核心运行时、不宣称商用性能等价。参照 [架构工作流](../development/workflow.md#architecture-gate-before-implementation) 每次重新审阅最新 main。

## 直接影响实施的源码发现

1. **Singleflight、Shared Position Sync 不需要从零发明。** 固定库的 [`Config.UseSingleFlight`](https://github.com/centrifugal/centrifuge/blob/v0.40.1/config.go) 开启 history / presence / presence stats（还有 Map 查询分组）合并；[Node 实现](https://github.com/centrifugal/centrifuge/blob/v0.40.1/node.go) 使用进程级 group，history key 有频道、epoch/offset、limit、reverse 和 meta TTL，**没有 NexVox 授权域或业务 broker 标识**。同进程跨 Node、路由、broker 或权限域时，先证明无共享歧义再开启。[`ChannelMediumOptions.SharedPositionSync`](https://github.com/centrifugal/centrifuge/blob/v0.40.1/channel_medium.go) 是已公开的实验性原语；它不是 Gap Repair，不是跨节点的权限状态同步。NexVox [Adapter](../../internal/realtime/centrifuge/adapter.go) 的进程级 Singleflight 仍关闭；共享位置仅允许自有快照配置显式启用，见 E13。
2. **Gap Repair 单列。** 查过当前已固定库的 Node、Hub、medium 及 recovery 调用链；不以普通 `Recoverable` 或 stream-top 检查冒充 PRO 节点先修缝再广播。若要独立实现，先界定同权限 epoch、最大缺口/队列/超时、换代和降级；不适用时以可恢复失败响应和授权历史重同步为准。
3. **批处理、标签和 Delta 也有库原语。** [`ConnectReply.WriteDelay`](https://github.com/centrifugal/centrifuge/blob/v0.40.1/events.go)、[`UseWriteBufferPool`](https://github.com/centrifugal/centrifuge/blob/v0.40.1/handler_websocket.go)、[`AllowedDeltaTypes`、`ServerTagsFilter`](https://github.com/centrifugal/centrifuge/blob/v0.40.1/options.go) 先复用再基准。固定版 **ServerTagsFilter 与 Delta 不可同时用于同一订阅**；对这些订阅原生 History 会拒绝，恢复时应用服务端标签检查。客户端标签只为流量/展示，不能替代身份、租户、会话、成员和消息可见性。未版本化的授权语义不进入缓存。
4. **Namespace Engines 也不是第二套 Broker。** 固定库有 [`GetBroker/GetPresenceManager`](https://github.com/centrifugal/centrifuge/blob/v0.40.1/config.go)。要保留统一 typed routing 与单一生命周期所有者，测试同名跨租户、混合 broker 隔离、回滚及恢复位置，再考虑真实多后端。现有可选 Valkey 分片不能代替可靠的原应用实例恢复证据。
5. **NexVox 的业务边界独立。** Cognito→玩家角色、World/Guild/Alliance/Party/Raid/Map/Proximity/Trade/System、私聊双向屏蔽和历史可见性、GameLift 与 DynamoDB 权威状态不应下沉给通用 broker。Map 聊天不是 Map key-value 状态，更不是战斗/物理同步。触达推送不是离线聊天已读/未读的前置条件。

## 如何读状态

- “已/部分/未接/拒绝”是 **NexVox** 观察，不代表供应商功能缺失。**没有找到应用路径**的条目按未接验收，不能说库里没有。Native 列区分已固定库原语、OSS 服务编排和 NexVox 业务独立实现。
- “受审批网关”是放在正式二进制里的受限 receiver-gateway 入口，**不是已部署**。本地 CLI、签名 AWS Emulator、真实 TLS Valkey、客户端帧、CI 和真实 AWS/Gamelift 是不同证据。从本快照 **没有确认任一行完成整个生产环境验收**；“无”表示没有可引用的真实该项验证。
- 路径缩写：`rt/` → [internal/realtime/centrifuge](../../internal/realtime/centrifuge)，`gw/` → [internal/platform/gatewayhost](../../internal/platform/gatewayhost)，`api/` → [internal/api](../../internal/api)；其他为仓库相对路径。标注“无”或“未挂载”的行没有对应生产实现。
- “必须”是交付候选、并不自动激活；“延后”给出条件（必要时建立评估而非实现承诺）；“不适用”是当前范围的明确否决。每行关联原有 owner；不新建重复 Epic。验收项和既有 PR/测试通过 E/A 键映射。

## OSS：传输、订阅与连接

| ID / edition | 功能与用途 | NexVox 路径 | 实现 | Centrifuge 原生来源 | 正式入口 | 实验/生产 | 取舍和行动 | 既有 Issue / 验收 |
|---|---|---|---|---|---|---|---|---|
| CORE-01 · OSS | WSS/WS：双向原生连接 | rt/adapter.go; gw/gateway_edge.go | 已 | 原生 | 接收网关；本地写入 | E01；生产未签收 | 必须：复用 | [#381](https://github.com/lqepoch/nexvox/issues/381) [#385](https://github.com/lqepoch/nexvox/issues/385) [#386](https://github.com/lqepoch/nexvox/issues/386) · A01 |
| CORE-02 · OSS | JSON：可调试的 SDK 帧 | rt/adapter.go | 已 | 原生 | 网关路径；本地 | E01；生产未签收 | 必须：复用 | [#381](https://github.com/lqepoch/nexvox/issues/381) [#386](https://github.com/lqepoch/nexvox/issues/386) · A01 |
| CORE-03 · OSS | Protobuf：二进制帧兼容 | rt/adapter.go; rt/trade_v2.go | 已 | 原生 | 网关路径；本地 | E01；生产未签收 | 必须：复用、测 CPU | [#381](https://github.com/lqepoch/nexvox/issues/381) [#386](https://github.com/lqepoch/nexvox/issues/386) [#387](https://github.com/lqepoch/nexvox/issues/387) · A01 |
| CORE-04 · OSS | 连接多路复用：同一套接字订阅多频道 | rt/adapter.go; rt/typed_route_plan.go | 部分 | 原生 | 本地多路；受限网关 | E01；生产未签收 | 必须：统一频道引擎 | [#381](https://github.com/lqepoch/nexvox/issues/381) · A02 |
| CORE-05 · OSS | Ping/Pong 与心跳配置：发现断线、释放连接 | rt/adapter.go | 已继承 | 原生 | 随 WSS | E01; 未测峰值；生产未签收 | 必须：复用 | [#387](https://github.com/lqepoch/nexvox/issues/387) · A01 |
| CORE-06 · OSS | 发送队列/慢客户端：隔离背压 | rt/adapter.go; docs/architecture/capacity-planning.md | 部分 | 原生 | 基础路径 | E01; 无规定容量；生产未签收 | 必须：按数据调优 | [#387](https://github.com/lqepoch/nexvox/issues/387) · A13 |
| CORE-07 · OSS | 频道与命名空间：按许可和可靠性归类 | rt/typed_route_plan.go; internal/domain/channel | 部分 | 库频道；命名空间为服务器层 | 本地多种；网关受限 | E01 E02；生产未签收 | 必须：现有类型优先 | [#381](https://github.com/lqepoch/nexvox/issues/381) · A02 |
| CORE-08 · OSS | 客户端订阅/取消：按权限管理订阅生命周期 | rt/adapter.go; rt/protected_registration.go | 部分 | 原生 | 本网关受限；本地 | E01；生产未签收 | 必须：保留 deny-by-default | [#381](https://github.com/lqepoch/nexvox/issues/381) [#383](https://github.com/lqepoch/nexvox/issues/383) [#386](https://github.com/lqepoch/nexvox/issues/386) · A02 |
| CORE-09 · OSS | 服务端订阅/批量解绑：后台控制连接订阅 | rt/owned_group.go; internal/app/membershipdelta | 局部 | 原生原语 | 局部本地；无通用控制面 | E02；生产未签收 | 必须：受控语义，不承诺兼容 | [#381](https://github.com/lqepoch/nexvox/issues/381) [#383](https://github.com/lqepoch/nexvox/issues/383) · A03 |
| CORE-10 · OSS | 重连与重新订阅：网络抖动恢复连接 | rt/adapter.go; sdk | 部分；同一授权会话热重连，换 epoch 需重新订阅 | SDK 原生 | 受保护 World 有显式自有二进制入口，默认关闭 | E01 E06 E11 E12；生产未签收 | 必须：复用 SDK | [#384](https://github.com/lqepoch/nexvox/issues/384) [#386](https://github.com/lqepoch/nexvox/issues/386) · A04 |
| CORE-11 · OSS | SSE：单向浏览器事件与双向模拟 | rt/adapter.go（未挂载） | 未接 | 有上游 handler；服务组合独立 | 否 | 无；生产未签收 | 延后：无明确消费者 | [#386](https://github.com/lqepoch/nexvox/issues/386) · A14 |
| CORE-12 · OSS | HTTP streaming：HTTP 传输备选 | rt/adapter.go（未挂载） | 未接 | 有上游 handler；服务组合独立 | 否 | 无；生产未签收 | 延后：先完成 WSS | [#386](https://github.com/lqepoch/nexvox/issues/386) · A14 |
| CORE-13 · OSS | WebTransport：HTTP/3 传输备选 | rt/adapter.go（未挂载） | 未接 | 未验证当前 pin 提供对应正式 handler | 否 | 无；生产未签收 | 延后：客户端/代理支持 | [#386](https://github.com/lqepoch/nexvox/issues/386) · A14 |
| CORE-14 · OSS | 实时 gRPC 流：单向推流客户端 | internal/api/grpc/messages.go（业务 RPC 非实时流） | 未接 | 服务层 | 否 | 无；生产未签收 | 延后：保持现有 gRPC 契约 | [#386](https://github.com/lqepoch/nexvox/issues/386) · A14 |
| CORE-15 · OSS | 单向 WS 和双向模拟：兼容单向传输的终端 | rt/adapter.go（只挂双向原生 WS） | 未接 | 部分上游 transport 原语 | 否 | 无；生产未签收 | 延后：无已知消费者 | [#386](https://github.com/lqepoch/nexvox/issues/386) · A14 |
| CORE-16 · OSS | 官方 SDK：重连、更新 token 与事件 | sdk; go.mod | 部分 | 独立上游 SDK | 本地真实 Go/JS；引擎未验收 | E01 E06；生产未签收 | 必须：不复刻协议 | [#386](https://github.com/lqepoch/nexvox/issues/386) · A04 |
| CORE-17 · OSS | 连接/订阅/发布/RPC 代理：让外部业务作权威决定 | rt/adapter.go; api/http | 部分语义 | 库回调；OSS 代理协议服务层 | 内部权威回调；无通用代理 | E01 E02；生产未签收 | 延后通用代理；保留内嵌权限 | [#381](https://github.com/lqepoch/nexvox/issues/381) [#383](https://github.com/lqepoch/nexvox/issues/383) · A03 |
| CORE-18 · OSS | 客户端 RPC：持久连接上的业务调用 | rt/adapter.go（无通用挂载） | 未接 | 原生回调 | 否 | 无；生产未签收 | 延后：REST/gRPC 已覆盖业务 | [#381](https://github.com/lqepoch/nexvox/issues/381) · A03 |

## 消息、历史和运行语义

| ID / edition | 功能与用途 | NexVox 路径 | 实现 | Centrifuge 原生来源 | 正式入口 | 实验/生产 | 取舍和行动 | 既有 Issue / 验收 |
|---|---|---|---|---|---|---|---|---|
| MSG-01 · OSS | PUB/SUB 与可信发布：实时分发聊天 | rt/adapter.go; internal/app/publication | 已；按频道分级 | 原生 | 正式本地；网关仅收 | E01 E02 E05；生产未签收 | 必须：复用 | [#381](https://github.com/lqepoch/nexvox/issues/381) [#382](https://github.com/lqepoch/nexvox/issues/382) · A02 |
| MSG-02 · OSS | 客户端原生 Publish：客户端直接对 broker 发消息 | rt/adapter.go OnPublish | 明确拒绝 | 原生回调 | 否；业务发送独立 | E02；生产未签收 | 不适用：不能绕过消息授权 | [#381](https://github.com/lqepoch/nexvox/issues/381) [#383](https://github.com/lqepoch/nexvox/issues/383) · A03 |
| MSG-03 · OSS | 短时 Broker History：临时序列与补帧读 | rt/trade_history.go; rt/owned_world_recovery.go | 部分；Trade、受保护 World 短页 | 原生 | 显式本地 World 适配器；正式网关未开放 | E03 E11；生产未签收 | 必须：保留清晰短历史/持久历史边界 | [#381](https://github.com/lqepoch/nexvox/issues/381) [#382](https://github.com/lqepoch/nexvox/issues/382) [#384](https://github.com/lqepoch/nexvox/issues/384) · A04 |
| MSG-04 · OSS | Position/Epoch/Offset：定位流代与连续位置 | rt/owned_world_recovery_floor.go; rt/owned_world_recovery.go | 部分；保护会话与视野代次有界下界 | 原生 | 显式自有二进制入口；默认拒绝 | E03 E11 E12；生产未签收 | 必须：启用前绑定路由及权限版本 | [#384](https://github.com/lqepoch/nexvox/issues/384) [#383](https://github.com/lqepoch/nexvox/issues/383) · A04 |
| MSG-05 · OSS | 断线 Recovery：回放短时缺帧 | rt/owned_world_recovery.go; rt/protected_delivery.go | 部分；受保护 World 原生 JSON/Protobuf | 原生 | 仅自有签名模拟器二进制显式启用；默认关闭 | E03 E11 E12；生产未签收 | 必须：复用；epoch 不符触发授权重同步 | [#381](https://github.com/lqepoch/nexvox/issues/381) [#384](https://github.com/lqepoch/nexvox/issues/384) [#386](https://github.com/lqepoch/nexvox/issues/386) · A04 |
| MSG-06 · OSS | Cache recovery：重订阅给最后一条可替换状态 | rt/adapter.go（未启用） | 未接 | 原生 cache 机制按 pin 验证 | 否 | 无；生产未签收 | 延后：仅显式状态，不用于聊天 | [#381](https://github.com/lqepoch/nexvox/issues/381) · A05 |
| MSG-07 · OSS | 普通 Delta 压缩：历史或已知基准上的增量 | go.mod fdelta; rt/adapter.go 未启用 | 未接 | 原生 AllowedDeltaTypes / Fossil | 否 | 无；生产未签收 | 延后：先建立带宽和兼容证据 | [#386](https://github.com/lqepoch/nexvox/issues/386) [#387](https://github.com/lqepoch/nexvox/issues/387) · A06 |
| MSG-08 · OSS | 客户端 tags 过滤：客户端按标签选择展示 | rt/adapter.go; sdk（无产品契约） | 未接 | 原生 tags / SDK 层 | 否 | 无；生产未签收 | 延后：仅展示，不授权 | [#381](https://github.com/lqepoch/nexvox/issues/381) [#386](https://github.com/lqepoch/nexvox/issues/386) · A06 |
| MSG-09 · OSS | Presence/PresenceStats：已加入频道的活跃连接与统计 | rt/valkey/broker.go; rt/adapter.go | 部分；broker manager 存在 | 原生 | 仅基础本地组件；无完整对外接口 | E05; 非 presence 端到端；生产未签收 | 必须：按范围/配额提供可信视图 | [#383](https://github.com/lqepoch/nexvox/issues/383) · A07 |
| MSG-10 · OSS | Join/Leave：成员上线/离线提示 | rt/adapter.go; rt/protected_delivery.go | 受保护选项拒绝 | 原生 | 否；不等于成员权威 | E03 负例；生产未签收 | 延后：需求、隐私和风暴先验证 | [#383](https://github.com/lqepoch/nexvox/issues/383) · A07 |
| MSG-11 · OSS | Map subscriptions：实时键值状态、快照和逐键增量 | internal/domain/channel（地图聊天非 Map Sync） | 未接 | 原生类型与内存/Redis Map Broker；实验性 | 否 | 无；生产未签收 | 延后：只做可替换社交状态 | [#381](https://github.com/lqepoch/nexvox/issues/381) [#386](https://github.com/lqepoch/nexvox/issues/386) · A05 |
| MSG-12 · OSS | Shared poll subscriptions：共享轮询生成实时数据 | internal/service/wakeup（不同用途） | 未接 | 原生 SharedPollConfig/Manager；服务配置独立 | 否 | 无；生产未签收 | 延后：有真实拉取消费者才做 | [#381](https://github.com/lqepoch/nexvox/issues/381) · A05 |
| MSG-13 · OSS | Proxy subscription streams：每订阅后端 gRPC 流 | internal/api/grpc/messages.go（非流代理） | 未接 | OSS 服务层 | 否 | 无；生产未签收 | 延后：无已知消费者 | [#381](https://github.com/lqepoch/nexvox/issues/381) [#386](https://github.com/lqepoch/nexvox/issues/386) · A14 |
| MSG-14 · NexVox关联 | 持久聊天历史及缺口 fallback：持久存取、重新授权回填 | internal/app/durablehistory; rt/owned_world_snapshot.go; api/http/protected_world_bootstrap.go; internal/infrastructure/dynamo/protected_world_snapshot_authority.go | 部分；授权快照已进自有二进制，仍不是通用历史服务 | 业务独立；短 History 非替代 | 仅自有签名模拟器二进制挂私有 HTTPS，公开端点未挂载 | E04 E11 E12；生产未签收 | 必须：权威授权下补偿 | [#382](https://github.com/lqepoch/nexvox/issues/382) [#383](https://github.com/lqepoch/nexvox/issues/383) [#384](https://github.com/lqepoch/nexvox/issues/384) · A04 |
| MSG-15 · NexVox关联 | 可靠写入/Outbox：接收、落库、发布、读标独立 | internal/infrastructure/dynamo/protected_world_*; internal/app/dispatch | 部分 | 业务独立 | 正式本地；单分片真实链路 | E04；生产未签收 | 必须：补保留期后修复及实际多分片 | [#382](https://github.com/lqepoch/nexvox/issues/382) · A09 |

## OSS：安全与认证

| ID / edition | 功能与用途 | NexVox 路径 | 实现 | Centrifuge 原生来源 | 正式入口 | 实验/生产 | 取舍和行动 | 既有 Issue / 验收 |
|---|---|---|---|---|---|---|---|---|
| SEC-01 · OSS | JWT/JWKS 与代理认证：将验证主体映射为权威账号 | internal/identity/cognito; internal/app/identity; gw/run.go | 部分 | 库提供回调；验证/映射服务层 | 受控接收配置；本地真实链 | E01 E08；生产未签收 | 必须：不信客户端身份 | [#381](https://github.com/lqepoch/nexvox/issues/381) [#383](https://github.com/lqepoch/nexvox/issues/383) [#385](https://github.com/lqepoch/nexvox/issues/385) · A03 |
| SEC-02 · OSS | 连接刷新与强制断开：过期续签和撤销连接 | rt/protected_registration.go; internal/app/sessionregistry | 部分 | 原生 Disconnect/Refresh | 受保护范围；无通用控制面 | E08；生产未签收 | 必须：复用，验证实际 socket | [#383](https://github.com/lqepoch/nexvox/issues/383) [#386](https://github.com/lqepoch/nexvox/issues/386) · A03 |
| SEC-03 · OSS | 命名空间权限、私有频道 token、用户限定：发布、订阅、历史分别授权 | rt/typed_route_plan.go; internal/service/authorization; internal/app/privatepolicy | 部分语义 | 原生 hooks；业务独立 | 本地部分；通用配置不等价 | E02 E08；生产未签收 | 必须：复用 typed policy，不加隐式授权 | [#381](https://github.com/lqepoch/nexvox/issues/381) [#383](https://github.com/lqepoch/nexvox/issues/383) · A03 |
| SEC-04 · OSS | 粗粒度连接/请求预算：限制异常连接和命令 | rt/operation_budget.go; internal/app/sessionregistry | 部分 | 上游队列/连接原语；预算适配独立 | 本地 Subscribe/TradeHistory；接收槽限制 | E08；生产未签收 | 必须：低成本准入在远程读取前 | [#383](https://github.com/lqepoch/nexvox/issues/383) [#387](https://github.com/lqepoch/nexvox/issues/387) · A08 |
| SEC-05 · OSS | 服务端 API 鉴权和请求大小：限制后台操作凭据与输入 | api/http/protected_exchange.go; api/contract; internal/platform/preflight | 部分 | 服务层 | 已有类型化 API；无兼容端点 | E01 E08；生产未签收 | 必须：细分角色/范围，不统一共享密钥 | [#383](https://github.com/lqepoch/nexvox/issues/383) [#385](https://github.com/lqepoch/nexvox/issues/385) · A03 |

## 引擎、运维及集成

| ID / edition | 功能与用途 | NexVox 路径 | 实现 | Centrifuge 原生来源 | 正式入口 | 实验/生产 | 取舍和行动 | 既有 Issue / 验收 |
|---|---|---|---|---|---|---|---|---|
| OPS-01 · OSS | Memory Engine：单节点开发和最小启动 | rt/adapter.go; platform/devhost | 已 | 原生 | 仅本地；管理路径不回退 | E01；生产未签收 | 必须：只保留开发用途 | [#381](https://github.com/lqepoch/nexvox/issues/381) [#385](https://github.com/lqepoch/nexvox/issues/385) · A01 |
| OPS-02 · OSS | Redis/Valkey Engine：跨节点广播和短历史基础 | rt/valkey/broker.go; gw/managed_broker.go | 部分 | 原生 Redis Broker/Presence | 受审批网关；本地原生 TLS | E05；生产未签收 | 必须：复用已审拓扑 | [#384](https://github.com/lqepoch/nexvox/issues/384) [#385](https://github.com/lqepoch/nexvox/issues/385) · A10 |
| OPS-03 · OSS | Redis Cluster 普通 Pub/Sub：集群全局广播 | rt/valkey/broker.go; rt/valkey/cluster_ordinary_retained_test.go | 部分 | 原生 | 测试选择；正式不默认切换 | E05；生产未签收 | 必须：量化后选择；不能当无损 | [#384](https://github.com/lqepoch/nexvox/issues/384) · A10 |
| OPS-04 · OSS | Redis Sentinel：主从发现和切换 | rt/valkey（无正式 Sentinel 入口） | 未接 | 库/客户端能力需配置验收 | 否 | 无；生产未签收 | 延后：AWS 拓扑优先 | [#384](https://github.com/lqepoch/nexvox/issues/384) [#385](https://github.com/lqepoch/nexvox/issues/385) · A10 |
| OPS-05 · OSS | NATS broker：高吞吐短消息 | rt/valkey（当前选型） | 未接 | OSS broker 适配；非现有原生依赖 | 否 | 无；生产未签收 | 延后：无独立业务需求 | [#384](https://github.com/lqepoch/nexvox/issues/384) [#385](https://github.com/lqepoch/nexvox/issues/385) · A10 |
| OPS-06 · OSS | PostgreSQL broker/controller：PostgreSQL-only 部署或独立控制流 | rt/valkey; internal/infrastructure/dynamo | 未接 | OSS 服务器适配 | 否 | 无；生产未签收 | 延后：非默认存储/通信路线 | [#385](https://github.com/lqepoch/nexvox/issues/385) · A10 |
| OPS-07 · OSS | Redis + NATS 混合 broker：按数据/发布承担不同负载 | rt/valkey（单一后端配置） | 未接 | OSS server 组合 | 否 | 无；生产未签收 | 延后：有基线后再评估 | [#384](https://github.com/lqepoch/nexvox/issues/384) [#387](https://github.com/lqepoch/nexvox/issues/387) · A10 |
| OPS-08 · OSS | 托管 Redis 兼容和 TLS：兼容 Valkey，主机验证 | rt/valkey/protected_managed.go; gw/managed_broker.go | 部分 | 原生 TLS/地址；IAM 适配独立 | 签名网关有入口 | E05；托管未验收；生产未签收 | 必须：真实 IAM 到期/连接恢复 | [#384](https://github.com/lqepoch/nexvox/issues/384) [#385](https://github.com/lqepoch/nexvox/issues/385) · A10 |
| OPS-09 · OSS | Redis Serverless/Dragonfly/Memorystore：其他 Redis 兼容后端 | rt/valkey（无相应配置） | 未接 | 取决于协议/拓扑 | 否 | 无；生产未签收 | 延后：没有部署消费者 | [#385](https://github.com/lqepoch/nexvox/issues/385) · A10 |
| OPS-10 · OSS | 多节点集群和控制消息：节点间事件和协同 | rt/valkey; internal/platform/standalone | 部分 | 原生基本控制 | 本地多进程；网关受限 | E05；生产未签收 | 必须：不把控制广播变业务权威 | [#384](https://github.com/lqepoch/nexvox/issues/384) [#385](https://github.com/lqepoch/nexvox/issues/385) · A10 |
| OPS-11 · OSS | PostgreSQL Outbox Consumer：后端异步通知 | internal/app/outbox; internal/infrastructure/dynamo | 不等价 | OSS 服务层 | DynamoDB 专线路径 | E04；生产未签收 | 延后：当前单一存储路线 | [#382](https://github.com/lqepoch/nexvox/issues/382) · A09 |
| OPS-12 · OSS | Kafka Consumer：消费有序分区事件 | internal/app/outbox（未接 Kafka） | 未接 | OSS 服务层 | 否 | 无；生产未签收 | 延后：没有 Kafka 工作负载 | [#382](https://github.com/lqepoch/nexvox/issues/382) [#385](https://github.com/lqepoch/nexvox/issues/385) · A09 |
| OPS-13 · OSS | NATS JetStream Consumer：可持久异步队列 | internal/app/outbox（无 JetStream） | 未接 | OSS 服务层 | 否 | 无；生产未签收 | 延后：无业务消费者 | [#382](https://github.com/lqepoch/nexvox/issues/382) [#385](https://github.com/lqepoch/nexvox/issues/385) · A09 |
| OPS-14 · OSS | Redis Streams Consumer：异步 Redis 事件流 | internal/infrastructure/dynamo（不是 Redis Streams） | 未接 | OSS 服务层 | 否 | 无；生产未签收 | 延后：不并列维护两套 outbox | [#382](https://github.com/lqepoch/nexvox/issues/382) · A09 |
| OPS-15 · OSS | Google Cloud Pub/Sub Consumer：GCP 消息队列 | internal/app/outbox（无此适配） | 未接 | OSS 服务层 | 否 | 无；生产未签收 | 不适用：AWS 主线 | [#385](https://github.com/lqepoch/nexvox/issues/385) · A09 |
| OPS-16 · OSS | AWS SQS Consumer：AWS 异步事件接入 | internal/infrastructure/dynamo（非 SQS） | 未接 | OSS 服务层 | 否 | 无；生产未签收 | 延后：出现独立异步消费者再建 | [#382](https://github.com/lqepoch/nexvox/issues/382) [#385](https://github.com/lqepoch/nexvox/issues/385) · A09 |
| OPS-17 · OSS | Azure Service Bus Consumer：Azure 消息队列 | internal/app/outbox（无此适配） | 未接 | OSS 服务层 | 否 | 无；生产未签收 | 不适用：AWS 主线 | [#385](https://github.com/lqepoch/nexvox/issues/385) · A09 |
| OPS-18 · OSS | Prometheus 基础指标：进程/连接/操作计量 | internal/observability; platform/localops; rt/adapter.go | 部分；有诊断，未宣称全集 | 原生库计数/服务导出不同 | 本地低层；无生产采集验收 | E09；生产未签收 | 必须：低基数、最小可用仪表板 | [#385](https://github.com/lqepoch/nexvox/issues/385) [#387](https://github.com/lqepoch/nexvox/issues/387) · A11 |
| OPS-19 · OSS | Graphite/Grafana/日志/健康：可部署告警与生命周期信号 | platform/localops; platform/protectedruntime/host.go; internal/observability | 部分；无 Graphite 接入 | 服务层 | 受审批私有 readiness；日志部分 | E09；生产未签收 | 必须：健康/告警；Graphite 兼容不适用 | [#385](https://github.com/lqepoch/nexvox/issues/385) [#387](https://github.com/lqepoch/nexvox/issues/387) · A11 |
| OPS-20 · OSS | Admin UI：调试、节点与运营 | internal/platform/preflight（无运营 UI） | 未接 | OSS 服务层 | 否 | 无；生产未签收 | 必须：仅最小独立后台，不复制界面 | [#385](https://github.com/lqepoch/nexvox/issues/385) [#387](https://github.com/lqepoch/nexvox/issues/387) · A12 |
| OPS-21 · OSS | 配置/CLI/容器编排：部署、检查、回滚 | cmd/nexvox; deploy/terraform; internal/platform/preflight | 部分 | 服务层 | 签名入口；没有生产部署证据 | E09；生产未签收 | 必须：AWS 可审部署；通用编排延后 | [#385](https://github.com/lqepoch/nexvox/issues/385) · A11 |
| OPS-22 · OSS/PRO | 社区/付费支持、安装与许可：发行、支持及法律条款 | docs/architecture/dependency-management.md（不对接商业授权） | 非产品功能 | 否 | 否 | 无；生产未签收 | 不适用：不复刻授权/收费支持 | [#235](https://github.com/lqepoch/nexvox/issues/235) · A15 |

## PRO 公共能力细分

| ID / edition | 功能与用途 | NexVox 路径 | 实现 | Centrifuge 原生来源 | 正式入口 | 实验/生产 | 取舍和行动 | 既有 Issue / 验收 |
|---|---|---|---|---|---|---|---|---|
| PRO-01 · PRO | Singleflight：合并同权限的并发查询 | internal/service/wakeup/coalescer.go（唤醒非查询） | 未接查询层 | 原生 Config.UseSingleFlight；组为进程级 | 否 | 无；生产未签收 | 必须：共享键含可见性/epoch，不缓存授权异常 | [#384](https://github.com/lqepoch/nexvox/issues/384) [#387](https://github.com/lqepoch/nexvox/issues/387) · A16 |
| PRO-02 · PRO | Shared Position Sync：同节点复用流位置查询 | rt/adapter.go; rt/owned_world_recovery.go | 部分；同路由按视野版本隔离 | 原生 GetChannelMediumOptions/SharedPositionSync（实验性） | 自有签名快照配置显式启用；默认关闭 | E13；生产未签收 | 必须：保持原授权栅栏；扩容前验证故障和性能 | [#384](https://github.com/lqepoch/nexvox/issues/384) [#387](https://github.com/lqepoch/nexvox/issues/387) · A16 |
| PRO-03 · PRO | Gap Repair：节点发现缺口后单次补齐 | rt/adapter.go; internal/app/dispatch | 未接 | 普通 Recovery 原生；节点修复独立 | 否 | 无；生产未签收 | 必须：有界等待，歧义转授权重同步 | [#384](https://github.com/lqepoch/nexvox/issues/384) [#382](https://github.com/lqepoch/nexvox/issues/382) · A04 |
| PRO-04 · PRO | 分片 Pub/Sub：按 slot 减少跨集群广播 | rt/valkey/broker.go; rt/valkey/cluster_handoff_test.go | 部分；保留 socket 切换未合格 | 库有分片 Pub/Sub，非 PRO 节点组模式 | 配置可选；不在网关默认启用 | E05；生产未签收 | 必须验证候选；保留可靠同安全基线 | [#384](https://github.com/lqepoch/nexvox/issues/384) · A10 |
| PRO-05 · PRO | 按节点分组的分片订阅：减少集群订阅连接 | rt/valkey/broker.go | 未验证/未接 | 当前 pin 无已验证模式 | 否 | 无；生产未签收 | 延后：取决于分片可靠性与连接成本 | [#384](https://github.com/lqepoch/nexvox/issues/384) [#387](https://github.com/lqepoch/nexvox/issues/387) · A10 |
| PRO-06 · PRO | 批处理心跳/Presence/内存优化：降低空闲开销 | rt/adapter.go; internal/app/sessionregistry（权限复核不是此优化） | 部分继承库性能；无产品等价 | 原子操作/缓冲通用；PRO 策略独立 | 基础 WSS | E01；无性能等价；生产未签收 | 延后：pprof 定位后启用原生 | [#387](https://github.com/lqepoch/nexvox/issues/387) · A13 |
| PRO-07 · PRO | 高级写批处理/传输 buffer pool：合并写入，控制延迟/内存 | rt/adapter.go; platform/transporthost | 部分；未场景专项启用 | 原生 ConnectReply.WriteDelay 与 WebsocketConfig.UseWriteBufferPool | 仅库默认 | 无基准；生产未签收 | 必须：以 A/B 决定开关 | [#387](https://github.com/lqepoch/nexvox/issues/387) · A13 |
| PRO-08 · PRO | at-most-once Delta：无历史流增量节流 | rt/adapter.go | 未接 | 基础 fdelta 原语；完整行为不等价 | 否 | 无；生产未签收 | 延后：先真实 JSON/Protobuf 原生验证 | [#386](https://github.com/lqepoch/nexvox/issues/386) [#387](https://github.com/lqepoch/nexvox/issues/387) · A06 |
| PRO-09 · PRO | Channel compaction：合并可替换数据，减少广播 | internal/app/publication（无此行为） | 未接 | 非已确认原生运行功能 | 否 | 无；生产未签收 | 延后：仅状态；持久聊天不适用 | [#381](https://github.com/lqepoch/nexvox/issues/381) [#387](https://github.com/lqepoch/nexvox/issues/387) · A05 |
| PRO-10 · PRO | Publish debouncing：抑制短时间重复状态发布 | internal/app/send（幂等非 debounce） | 未接 | 服务策略 | 否 | 无；生产未签收 | 延后：聊天、回执、权限变化不适用 | [#381](https://github.com/lqepoch/nexvox/issues/381) [#387](https://github.com/lqepoch/nexvox/issues/387) · A05 |
| PRO-11 · PRO | Grouped pubs/Redis 副本分流：降低 backend 调用与读压力 | rt/valkey; internal/app/publication | 未接 | 部分基础原语；策略独立 | 否 | 无；生产未签收 | 延后：测顺序、复制滞后、P99 | [#384](https://github.com/lqepoch/nexvox/issues/384) [#387](https://github.com/lqepoch/nexvox/issues/387) · A10 |
| PRO-12 · PRO | Namespace Engines：每类频道选择独立 broker | rt/typed_route_plan.go; gw/managed_broker.go | 未接；typed route ≠ Engine | 原生 GetBroker/GetPresenceManager；命名空间编排需应用验证 | 否 | 无；生产未签收 | 必须先完成架构验证；具性价比再启用多后端 | [#381](https://github.com/lqepoch/nexvox/issues/381) [#384](https://github.com/lqepoch/nexvox/issues/384) [#385](https://github.com/lqepoch/nexvox/issues/385) · A10 |
| PRO-13 · PRO | Redis/NATS 专用 Controller：隔离控制和数据负载 | rt/valkey/broker.go | 部分；无独立生产控制面配置 | 库 Controller 接口；独立组合 | 共享本地 broker；无路由声明 | E05；生产未签收 | 延后：先量化控制流挤占 | [#384](https://github.com/lqepoch/nexvox/issues/384) [#385](https://github.com/lqepoch/nexvox/issues/385) [#387](https://github.com/lqepoch/nexvox/issues/387) · A10 |
| PRO-14 · PRO | 每操作限流：按操作令牌桶和错误上限 | rt/operation_budget.go | 部分；Subscribe/TradeHistory | 业务适配，非整套 PRO | 本地有限；网关未覆盖全部 | E08；生产未签收 | 必须：按操作边界复用，先拒绝再读权威 | [#383](https://github.com/lqepoch/nexvox/issues/383) [#387](https://github.com/lqepoch/nexvox/issues/387) · A08 |
| PRO-15 · PRO/目标 | 连接/IP/账号/角色预算：抵抗多连接和准入尖峰 | internal/app/sessionregistry; api/http/send.go | 部分本地容量；未统一预算 | 独立策略 | 接收网关仅注册上限；其余局部 | E08；生产未签收 | 必须：可信 IP 边缘、权威账号作用域 | [#383](https://github.com/lqepoch/nexvox/issues/383) [#387](https://github.com/lqepoch/nexvox/issues/387) · A08 |
| PRO-16 · PRO/目标 | 频道/命名空间/租户/集群限流：服务器共享配额和故障隔离 | internal/app/localchat; rt/operation_budget.go | 部分本地消息配额；无全局预算 | 业务独立 | 本地单进程；无共享限流验收 | E08；生产未签收 | 必须：分层策略，跨节点按实际证据 | [#383](https://github.com/lqepoch/nexvox/issues/383) [#387](https://github.com/lqepoch/nexvox/issues/387) · A08 |
| PRO-17 · PRO | Channel Capabilities：连接与订阅动作细粒度权限 | internal/service/authorization; internal/app/identity | 部分业务语义 | 库 hooks；能力表达独立 | 本地硬编码类型；部分网关权威 | E02 E08；生产未签收 | 必须：复用权限模型，不让标签授予权限 | [#381](https://github.com/lqepoch/nexvox/issues/381) [#383](https://github.com/lqepoch/nexvox/issues/383) · A03 |
| PRO-18 · PRO | Channel Patterns：URL 风格动态路由配置 | internal/domain/channel; rt/typed_route_plan.go | 部分 typed route，非动态 DSL | 独立 | 明确类型；无动态兼容 | E02；生产未签收 | 延后：不为语法重构安全边界 | [#381](https://github.com/lqepoch/nexvox/issues/381) · A02 |
| PRO-19 · PRO | CEL 权限表达式：按 operator 配置执行策略 | internal/service/authorization | 未接 | 独立/CEL-Go 可做候选 | 否 | 无；生产未签收 | 延后：先约束表达能力与成本 | [#383](https://github.com/lqepoch/nexvox/issues/383) · A03 |
| PRO-20 · PRO | 服务器端 publication tags 过滤：服务端控制每订阅者可见标签 | rt/adapter.go; internal/app/publication | 未接 | 原生 ServerTagsFilter；和 Delta 不可组合，History 拒绝 | 否 | 无；生产未签收 | 必须：频道有选择投递需求时复用；权限仍由服务控制 | [#381](https://github.com/lqepoch/nexvox/issues/381) [#383](https://github.com/lqepoch/nexvox/issues/383) · A06 |
| PRO-21 · PRO | 用户封禁/跨节点断开：阻断接入并请求活跃连接关闭 | internal/app/sessionregistry/account_ban.go; internal/app/sessionrevocation | 部分 | 断开原语；持久封禁独立 | 本地/受限注册路径；没有完成集群推送 | E08；生产未签收 | 必须：权威封禁、实际旧 socket 验证 | [#383](https://github.com/lqepoch/nexvox/issues/383) · A03 |
| PRO-22 · PRO | Token Revocation JTI：吊销指定 token | internal/app/sessionrevocation; internal/identity/cognito | 代际机制非 JTI 等价 | 独立安全机制 | 无通用精确 JTI API | E08；生产未签收 | 必须：先完成可验证撤销语义；如需 JTI 则按 issuer 限界 | [#383](https://github.com/lqepoch/nexvox/issues/383) · A03 |
| PRO-23 · PRO | Invalidate IAT：按用户/发放时间撤销 | internal/app/identity; internal/app/sessionrevocation | 代际机制非 IAT 分界 | 独立 | 无通用时间 cutoff | E08；生产未签收 | 必须：明确代际/时间契约；不得混用 | [#383](https://github.com/lqepoch/nexvox/issues/383) · A03 |
| PRO-24 · PRO | 多个 JWKS issuer：同服务验证多可信身份源 | internal/identity/cognito; gw/run.go | 单个已配置发行者；无多源 | 库认证 hooks；信任编排独立 | 受审批单发行者 | E08；生产未签收 | 延后：不自动信任未知域 | [#383](https://github.com/lqepoch/nexvox/issues/383) [#385](https://github.com/lqepoch/nexvox/issues/385) · A03 |
| PRO-25 · PRO | JWT claims 取 Meta：从受信声明提取受限连接属性 | internal/app/identity; internal/infrastructure/dynamo | 部分：Cognito 权威映射，不是任意 Meta | 服务层 | 具范围身份映射；无通用配置 | E08；生产未签收 | 延后通用；保持角色映射 | [#383](https://github.com/lqepoch/nexvox/issues/383) · A03 |
| PRO-26 · PRO | Client Labels：受信标签用于筛选与指标 | internal/app/sessionregistry; internal/observability | 未接 | 独立 | 否 | 无；生产未签收 | 延后：标签基数和权限先审核 | [#383](https://github.com/lqepoch/nexvox/issues/383) [#385](https://github.com/lqepoch/nexvox/issues/385) [#387](https://github.com/lqepoch/nexvox/issues/387) · A11 |
| PRO-27 · PRO | JWKS Server API auth：后台服务持 scoped JWT 执行命令 | api/http; internal/platform/preflight | 局部可信入口；没有通用 Server API | 服务层 | NexVox typed API；无 PRO 契约 | E08；生产未签收 | 必须：服务身份、审计、精确操作；不套玩家 token | [#383](https://github.com/lqepoch/nexvox/issues/383) [#385](https://github.com/lqepoch/nexvox/issues/385) · A03 |
| PRO-28 · PRO | label_filter / all_users：服务端批量目标选择 | internal/app/sessionregistry; internal/app/sessionrevocation | 未接 | 服务策略 | 否 | 无；生产未签收 | 不适用：不暴露通用跨租户广播控制；如需运营另做窄接口 | [#383](https://github.com/lqepoch/nexvox/issues/383) [#385](https://github.com/lqepoch/nexvox/issues/385) · A12 |
| PRO-29 · PRO | User Status API：好友/公会活动态和最近活动 | internal/app/sessionregistry（物理会话非活动） | 未接 | 独立业务 | 否 | 无；生产未签收 | 必须：活动时间、游戏在线和订阅分开 | [#383](https://github.com/lqepoch/nexvox/issues/383) · A07 |
| PRO-30 · PRO | Connections API：授权查看物理连接及范围 | internal/app/sessionregistry | 部分本地登记；无集群查询 | 库 Client/Hub 原语；API 独立 | 本地索引；无产品接口 | E08；生产未签收 | 必须：精确主体、分页、授权及隐私 | [#383](https://github.com/lqepoch/nexvox/issues/383) · A07 |
| PRO-31 · PRO | 连接自定义 Meta/快照：诊断连接或频道瞬时状态 | internal/app/sessionregistry; rt/adapter.go | 部分身份属性；未接快照 | 库原始元数据/统计原语；产品独立 | 否 | E08 非快照；生产未签收 | 延后：先状态接口，再单独审运营快照 | [#383](https://github.com/lqepoch/nexvox/issues/383) [#385](https://github.com/lqepoch/nexvox/issues/385) · A12 |
| PRO-32 · PRO | Occupied/Vacated hooks：有人/无人时启停外部数据 | rt/protected_registration.go | 未接频道生命周期事件 | 库 subscription hooks；集群触发器独立 | 否 | 无；生产未签收 | 延后：产品需要时只当提示 | [#383](https://github.com/lqepoch/nexvox/issues/383) · A07 |
| PRO-33 · PRO | Cache empty hook：懒加载缺失状态 | internal/service/wakeup（不同） | 未接 | 独立编排 | 否 | 无；生产未签收 | 延后：随选定缓存状态场景 | [#381](https://github.com/lqepoch/nexvox/issues/381) · A05 |
| PRO-34 · PRO | Map cache layer：提升初始 Map 状态读取 | internal/domain/channel（地图聊天不同） | 未接 | 服务层 | 否 | 无；生产未签收 | 延后：Map 交付后评估 | [#381](https://github.com/lqepoch/nexvox/issues/381) [#387](https://github.com/lqepoch/nexvox/issues/387) · A05 |
| PRO-35 · PRO | Map PG replicas + fan-out：横向扩展状态存取 | internal/infrastructure/dynamo（非 Map Broker） | 未接 | OSS/PRO Map 服务适配不同 | 否 | 无；生产未签收 | 延后：当前 AWS 默认方案无必要 PG | [#385](https://github.com/lqepoch/nexvox/issues/385) [#387](https://github.com/lqepoch/nexvox/issues/387) · A05 |
| PRO-36 · PRO | Map Redis Cluster sharded：按分片扩展 Map 流 | rt/valkey/broker.go（聊天非 Map） | 未接 | 分片 broker 原语；Map 独立 | 否 | 无；生产未签收 | 延后：先 Map 和 Valkey 可靠性 | [#384](https://github.com/lqepoch/nexvox/issues/384) · A05 |
| PRO-37 · PRO | Map per-namespace brokers：不同 Map 用不同存储 | rt/typed_route_plan.go（非 Map） | 未接 | 服务层 | 否 | 无；生产未签收 | 延后：有多种状态存储需求后 | [#381](https://github.com/lqepoch/nexvox/issues/381) [#385](https://github.com/lqepoch/nexvox/issues/385) · A05 |
| PRO-38 · PRO | Shared Poll 初始缓存：立即把初始值发给新订阅者 | internal/service/wakeup（非 Shared Poll） | 未接 | 服务层 | 否 | 无；生产未签收 | 延后：基础 Shared Poll 有消费者后 | [#381](https://github.com/lqepoch/nexvox/issues/381) · A05 |
| PRO-39 · PRO | Shared Poll Delta：增量传输聚合轮询更新 | rt/adapter.go（无 Shared Poll） | 未接 | 产品数据面 | 否 | 无；生产未签收 | 延后：基础状态路由和带宽基线后 | [#381](https://github.com/lqepoch/nexvox/issues/381) [#387](https://github.com/lqepoch/nexvox/issues/387) · A06 |
| PRO-40 · PRO | Shared Poll 通知快路：不用等下次轮询即可唤醒 | internal/service/wakeup（非该协议） | 未接 | 独立 | 否 | 无；生产未签收 | 延后：需要明确缓存数据权威 | [#381](https://github.com/lqepoch/nexvox/issues/381) · A05 |
| PRO-41 · PRO | Shared Poll 自适应背压：控制慢后端轮询负载 | internal/service/wakeup（不同） | 未接 | 独立 | 否 | 无；生产未签收 | 延后：有消费延迟数据后 | [#381](https://github.com/lqepoch/nexvox/issues/381) [#387](https://github.com/lqepoch/nexvox/issues/387) · A13 |
| PRO-42 · PRO | Shared Poll relay：集中轮询的独立中继 | 无 | 未接；对标页注明仍未正式支持 | 非已发布原语 | 否 | 无；生产未签收 | 不适用现阶段：不基于预告承诺 | [#235](https://github.com/lqepoch/nexvox/issues/235) · A15 |
| PRO-43 · PRO | ClickHouse 分析/趋势/Flight Recorder：聚合或定位连接事件 | internal/observability; platform/localops | 未接 ClickHouse | 服务层 | 否 | 无；生产未签收 | 延后：先 AWS 原生隐私统计；不发消息原文 | [#385](https://github.com/lqepoch/nexvox/issues/385) [#387](https://github.com/lqepoch/nexvox/issues/387) · A11 |
| PRO-44 · PRO | 用户与频道实时 Trace：调试指定连接/频道 | internal/observability/logging | 有固定事件；无原始流 Trace | 服务层 | 局部日志；Trace 未接 | E09；生产未签收 | 延后：只做脱敏、时限、严格运营授权 | [#385](https://github.com/lqepoch/nexvox/issues/385) [#387](https://github.com/lqepoch/nexvox/issues/387) · A11 |
| PRO-45 · PRO | Admin OIDC/SSO：后台登录和每操作校验 | internal/platform/preflight; internal/identity/cognito（不是管理 UI） | 未接管理 UI | 服务层 | 否 | 无；生产未签收 | 必须：后台成形时用受控企业身份 | [#385](https://github.com/lqepoch/nexvox/issues/385) · A12 |
| PRO-46 · PRO | Admin RBAC / 审计日志：管理员权限和操作追责 | internal/service/authorization; internal/observability | 业务权限部分；非后台 RBAC | 服务层 | 运营闭环未挂载 | E09 非管理审计；生产未签收 | 必须：最小后台可审计 | [#383](https://github.com/lqepoch/nexvox/issues/383) [#385](https://github.com/lqepoch/nexvox/issues/385) · A12 |
| PRO-47 · PRO | 配置查看器、CPU/RSS 快照：检查运行配置和进程占用 | internal/platform/preflight; platform/localops | 局部离线/本地；无界面 | 服务层 | 无完整管理读面 | E09；生产未签收 | 延后：仅显示脱敏有效配置 | [#385](https://github.com/lqepoch/nexvox/issues/385) [#387](https://github.com/lqepoch/nexvox/issues/387) · A11 |
| PRO-48 · PRO | 增强 Prometheus/OTEL 指标桥：分维度指标及跨环境可观测性 | internal/observability; platform/localops | 部分诊断，无桥接证据 | 部分库指标；桥接独立 | 无托管采集验收 | E09；生产未签收 | 必须：最小可观测性；桥接按部署价值 | [#385](https://github.com/lqepoch/nexvox/issues/385) [#387](https://github.com/lqepoch/nexvox/issues/387) · A11 |
| PRO-49 · PRO | FCM/APNs/HMS/WebPush：离线主动通知 | internal/service/privatemessage（仅业务消息） | 四种均未接 | 独立推送服务 | 否 | 无；生产未签收 | 延后：四种分别按目标端、同意及预算 | [#382](https://github.com/lqepoch/nexvox/issues/382) [#385](https://github.com/lqepoch/nexvox/issues/385) · A14 |
| PRO-50 · PRO | 设备令牌和主题管理：按设备/用户/主题路由离线推送 | internal/app/sessionregistry（非设备注册） | 未接 | 独立 | 否 | 无；生产未签收 | 延后：推送需求确认后做轮换和撤销 | [#383](https://github.com/lqepoch/nexvox/issues/383) [#385](https://github.com/lqepoch/nexvox/issues/385) · A14 |
| PRO-51 · PRO | 推送时区、本地化、模板及队列：定时离线通知投递 | internal/app/outbox（非通知队列） | 未接 | 服务层 | 否 | 无；生产未签收 | 延后：需同意、幂等及供应商测试 | [#382](https://github.com/lqepoch/nexvox/issues/382) [#385](https://github.com/lqepoch/nexvox/issues/385) · A14 |

## OSS/PRO API 逐 RPC 核对

| ID / edition | 功能与用途 | NexVox 路径 | 实现 | Centrifuge 原生来源 | 正式入口 | 实验/生产 | 取舍和行动 | 既有 Issue / 验收 |
|---|---|---|---|---|---|---|---|---|
| API-01 · OSS | Publish：一个频道发布 | api/http/send.go; rt/adapter.go | 业务实际实现 | 原生 Publish | 本地可信入口 | E02；生产未签收 | 必须：typed 路径并限制主体 | [#381](https://github.com/lqepoch/nexvox/issues/381) [#382](https://github.com/lqepoch/nexvox/issues/382) · A03 |
| API-02 · OSS | Broadcast：多频道发送 | api/http/world_broadcast.go; api/http/system_announcement.go | 部分业务广播 | 可循环原生 Publish；Server API 独立 | 本地主体特定路由 | E02；生产未签收 | 必须：业务扇出；不复制无范围广播 | [#381](https://github.com/lqepoch/nexvox/issues/381) · A03 |
| API-03 · OSS | Batch：批请求及逐项响应 | api/contract; api/http（未挂载通用 Batch） | 未接 | 服务层 | 否 | 无；生产未签收 | 延后：先消除输入放大和部分失败风险 | [#381](https://github.com/lqepoch/nexvox/issues/381) [#383](https://github.com/lqepoch/nexvox/issues/383) · A03 |
| API-04 · OSS | Subscribe：后台订阅指定连接或用户 | rt/owned_group.go; rt/adapter.go | 局部语义 | 库原语 | 局部本地 | E02；生产未签收 | 必须：现有归属与成员栅栏 | [#381](https://github.com/lqepoch/nexvox/issues/381) [#383](https://github.com/lqepoch/nexvox/issues/383) · A03 |
| API-05 · OSS | Unsubscribe：后台撤销订阅 | rt/owned_group.go; internal/app/membershipdelta | 局部语义 | 库原语 | 局部本地 | E02；生产未签收 | 必须：证明撤销后原 socket | [#383](https://github.com/lqepoch/nexvox/issues/383) · A03 |
| API-06 · OSS | Disconnect：后台关闭用户连接 | rt/protected_registration.go; internal/app/sessionregistry | 部分 | 库原语 | 登记连接上异步 | E08；生产未签收 | 必须：核对 generation，不把请求当断开 | [#383](https://github.com/lqepoch/nexvox/issues/383) · A03 |
| API-07 · OSS | Refresh：后台刷新连接期限或信息 | internal/app/identity; rt/adapter.go | 局部认证生命周期；无通用 API | 库原语 | 无兼容入口 | E08；生产未签收 | 必须：保留不可续订已撤销能力 | [#383](https://github.com/lqepoch/nexvox/issues/383) [#386](https://github.com/lqepoch/nexvox/issues/386) · A03 |
| API-08 · OSS | Presence：列出频道会话 | rt/valkey/broker.go | 部分 manager | 库原语 | 无玩家可用完整 API | E05 非端到端；生产未签收 | 必须：访问范围、分页、硬限 | [#383](https://github.com/lqepoch/nexvox/issues/383) · A07 |
| API-09 · OSS | PresenceStats：频道连接/用户计数 | rt/valkey/broker.go | 部分能力 | 库原语 | 无完整 API | 无；生产未签收 | 必须：区别账号与连接数 | [#383](https://github.com/lqepoch/nexvox/issues/383) · A07 |
| API-10 · OSS | History：查询 Broker 序列 | rt/trade_history.go; rt/owned_world_recovery.go; api/http/history.go | 部分；两种历史不得混用 | 库短历史 | 本地 Trade 和显式 World；网关未挂载 | E03 E11；生产未签收 | 必须：权限和可靠性分路 | [#382](https://github.com/lqepoch/nexvox/issues/382) [#384](https://github.com/lqepoch/nexvox/issues/384) · A04 |
| API-11 · OSS | HistoryRemove：删除 broker 历史 | api/http/world_history_hide.go（业务隐藏非清理） | 未接通用方法 | 库原语 | 否 | 无；生产未签收 | 延后：只有运营维护；不得删持久数据 | [#382](https://github.com/lqepoch/nexvox/issues/382) [#385](https://github.com/lqepoch/nexvox/issues/385) · A12 |
| API-12 · OSS | Info：查询节点信息 | platform/localops; platform/protectedruntime/host.go | 部分本地探针 | 原生节点指标；管理接口服务层 | 私有 readiness，非集群 Info | E09；生产未签收 | 必须：最小读面，不泄露内部配置 | [#385](https://github.com/lqepoch/nexvox/issues/385) [#387](https://github.com/lqepoch/nexvox/issues/387) · A11 |
| API-13 · OSS | Channels：按范围查询活跃频道 | internal/domain/channel; internal/app/worldruntime | 未接通用查询 | 库 Hub 原语；集群聚合服务层 | 否 | 无；生产未签收 | 延后：受限管理，不开放玩家扫描 | [#383](https://github.com/lqepoch/nexvox/issues/383) [#385](https://github.com/lqepoch/nexvox/issues/385) · A12 |
| API-14 · OSS | RPC：调度命名后端方法 | api/grpc/messages.go（非服务器 RPC 代理） | 未接通用方法 | RPC hooks；服务层 | 否 | 无；生产未签收 | 延后：有消费者才加 | [#381](https://github.com/lqepoch/nexvox/issues/381) · A03 |
| API-15 · PRO | Connections：按主体或表达式查询套接字 | internal/app/sessionregistry | 部分本地索引 | 库底层；该方法独立 | 无集群查看接口 | E08；生产未签收 | 必须：先精确主体，拒绝通配 | [#383](https://github.com/lqepoch/nexvox/issues/383) · A07 |
| API-16 · PRO | UpdateUserStatus：续写受信活动时间 | internal/app/sessionregistry（非活动存储） | 未接 | 独立 | 否 | 无；生产未签收 | 必须：可信时钟和有限更新频率 | [#383](https://github.com/lqepoch/nexvox/issues/383) · A07 |
| API-17 · PRO | GetUserStatus：按有限账号集查询最近活动 | internal/app/sessionregistry（非活动索引） | 未接 | 独立 | 否 | 无；生产未签收 | 必须：限制批量和社交可见性 | [#383](https://github.com/lqepoch/nexvox/issues/383) · A07 |
| API-18 · PRO | DeleteUserStatus：删除受控活动状态 | internal/app/sessionregistry（非活动数据） | 未接 | 独立 | 否 | 无；生产未签收 | 延后：随运维和删除策略 | [#383](https://github.com/lqepoch/nexvox/issues/383) · A07 |
| API-19 · PRO | BlockUser：封禁特定主体并请求踢出 | internal/app/sessionregistry/account_ban.go | 局部业务语义 | 断开原语；封禁独立 | 本地/受限 | E08；生产未签收 | 必须：租户和范围精确 | [#383](https://github.com/lqepoch/nexvox/issues/383) · A03 |
| API-20 · PRO | UnblockUser：解除封禁不恢复旧权限 | internal/app/sessionregistry/account_ban.go | 局部业务语义 | 独立 | 本地/受限 | E08；生产未签收 | 必须：不恢复旧会话资格 | [#383](https://github.com/lqepoch/nexvox/issues/383) · A03 |
| API-21 · PRO | RevokeToken：按 token ID 撤销 | internal/app/sessionrevocation | 代际非 JTI | 独立 | 无通用 API | E08；生产未签收 | 必须评审精确语义 | [#383](https://github.com/lqepoch/nexvox/issues/383) · A03 |
| API-22 · PRO | InvalidateUserTokens：按发放界限撤销用户 token | internal/app/sessionrevocation | 代际非 IAT | 独立 | 无通用 API | E08；生产未签收 | 必须评审发放界限语义 | [#383](https://github.com/lqepoch/nexvox/issues/383) · A03 |
| API-23 · PRO | DeviceRegister：绑定设备 token | 无 | 未接 | 独立 | 否 | 无；生产未签收 | 延后：推送和同意批准后 | [#385](https://github.com/lqepoch/nexvox/issues/385) · A14 |
| API-24 · PRO | DeviceUpdate：轮换设备 token | 无 | 未接 | 独立 | 否 | 无；生产未签收 | 延后：同设备授权校验 | [#385](https://github.com/lqepoch/nexvox/issues/385) · A14 |
| API-25 · PRO | DeviceRemove：删除设备 token 及资格 | 无 | 未接 | 独立 | 否 | 无；生产未签收 | 延后：验证注销与停止推送 | [#385](https://github.com/lqepoch/nexvox/issues/385) · A14 |
| API-26 · PRO | DeviceList：受控设备查询 | 无 | 未接 | 独立 | 否 | 无；生产未签收 | 延后：隐私和分页 | [#385](https://github.com/lqepoch/nexvox/issues/385) · A14 |
| API-27 · PRO | DeviceTopicList：读设备主题 | 无 | 未接 | 独立 | 否 | 无；生产未签收 | 延后：按设备所属主体 | [#385](https://github.com/lqepoch/nexvox/issues/385) · A14 |
| API-28 · PRO | DeviceTopicUpdate：更改设备订阅主题 | 无 | 未接 | 独立 | 否 | 无；生产未签收 | 延后：不能订阅无权租户主题 | [#385](https://github.com/lqepoch/nexvox/issues/385) · A14 |
| API-29 · PRO | UserTopicList：读取用户推送主题 | 无 | 未接 | 独立 | 否 | 无；生产未签收 | 延后：最小可见记录 | [#385](https://github.com/lqepoch/nexvox/issues/385) · A14 |
| API-30 · PRO | UserTopicUpdate：修改用户推送路由 | 无 | 未接 | 独立 | 否 | 无；生产未签收 | 延后：已授权绑定和同意 | [#385](https://github.com/lqepoch/nexvox/issues/385) · A14 |
| API-31 · PRO | SendPushNotification：即时或计划发通知 | internal/app/outbox（非推送 API） | 未接 | 独立 | 否 | 无；生产未签收 | 延后：供应商/预算/幂等 | [#382](https://github.com/lqepoch/nexvox/issues/382) [#385](https://github.com/lqepoch/nexvox/issues/385) · A14 |
| API-32 · PRO | UpdatePushStatus：管理通知状态 | 无 | 未接 | 独立 | 否 | 无；生产未签收 | 延后：别当玩家阅后回执 | [#385](https://github.com/lqepoch/nexvox/issues/385) · A14 |
| API-33 · PRO | CancelPush：撤销计划通知 | 无 | 未接 | 独立 | 否 | 无；生产未签收 | 延后：区分已发和排队 | [#385](https://github.com/lqepoch/nexvox/issues/385) · A14 |
| API-34 · OSS | MapPublish：更新一个 Map 状态项 | internal/domain/channel（非 Map） | 未接 | Map 实现与 API 分层 | 否 | 无；生产未签收 | 延后：批准非战斗状态场景 | [#381](https://github.com/lqepoch/nexvox/issues/381) · A05 |
| API-35 · OSS | MapRemove：删除一个 Map 状态项 | 无 | 未接 | Map API 服务层 | 否 | 无；生产未签收 | 延后：有版本的删除 | [#381](https://github.com/lqepoch/nexvox/issues/381) · A05 |
| API-36 · OSS | MapReadState：获取 Map 快照 | 无 | 未接 | Map API 服务层 | 否 | 无；生产未签收 | 延后：有界快照和重订阅 | [#381](https://github.com/lqepoch/nexvox/issues/381) · A05 |
| API-37 · OSS | MapReadStream：查询 Map 变更流 | 无 | 未接 | Map API 服务层 | 否 | 无；生产未签收 | 延后：状态差分恢复契约 | [#381](https://github.com/lqepoch/nexvox/issues/381) · A05 |
| API-38 · OSS | MapStats：读取 Map 状态统计 | 无 | 未接 | Map API 服务层 | 否 | 无；生产未签收 | 延后：有真实 Map 消费者 | [#381](https://github.com/lqepoch/nexvox/issues/381) [#387](https://github.com/lqepoch/nexvox/issues/387) · A05 |
| API-39 · OSS | MapClear：管理侧清空 Map | 无 | 未接 | Map API 服务层 | 否 | 无；生产未签收 | 延后：独立管理审计，不开放给普通玩家 | [#381](https://github.com/lqepoch/nexvox/issues/381) [#385](https://github.com/lqepoch/nexvox/issues/385) · A12 |
| API-40 · OSS | SharedPollPublish：给共享轮询状态发布新数据 | internal/service/wakeup（非 API） | 未接 | OSS 服务层 | 否 | 无；生产未签收 | 延后：有消费者后验证缓存一致性 | [#381](https://github.com/lqepoch/nexvox/issues/381) · A05 |

## 证据：已执行，不外推

| 键 | 源码与实际证据 | 边界 |
|---|---|---|
| E01 | [Adapter](../../internal/realtime/centrifuge/adapter.go)；[正式网关 #396](https://github.com/lqepoch/nexvox/pull/396)；[正式 owned leased writer #401](https://github.com/lqepoch/nexvox/pull/401) 的 `TestAWSEmulatorProtectedNativeLeasedWriter` 使用原生 WSS、实际签名模拟器、TLS Valkey 和逐帧回调，且检查持久游标；[签名工作流](../../.github/workflows/aws-emulator.yml) | 本地同机、受限路由；不是生产、WebTransport、UE、Unity 或规模验收 |
| E02 | [typed 路由](../../internal/realtime/centrifuge/typed_route_plan.go)、[REST send](../../internal/api/http/send.go)、[真实 owned typed group](../../internal/infrastructure/dynamo/protected_group_subscription_emulator_test.go)、[#388](https://github.com/lqepoch/nexvox/pull/388) | 对实际已覆盖的功能；不是通用服务端控制接口 |
| E03 | [Trade History](../../internal/realtime/centrifuge/trade_history.go) 和 [Trade History 授权/时限测试](../../internal/realtime/centrifuge/trade_history_test.go)；[保护订阅入口](../../internal/realtime/centrifuge/adapter.go) 对 unsupported options 显式拒绝 | 证明 Trade 短历史、默认保护入口拒绝及其不受显式 World 适配器影响；World 进度见 E11 |
| E04 | [单物理分片两路由 #400](https://github.com/lqepoch/nexvox/pull/400)、[持有租约的命令 #401](https://github.com/lqepoch/nexvox/pull/401)、[父完成持久化 #402](https://github.com/lqepoch/nexvox/pull/402)；[正式命令 fixture](../../internal/infrastructure/dynamo/protected_command_emulator_test.go) | 真正本地存储；[#409](https://github.com/lqepoch/nexvox/pull/409) 的无 Streams 补发仍由原 WSS 接收且保留上一视野候选，[#412](https://github.com/lqepoch/nexvox/pull/412) 的 1,000 个等待候选是确定性公平调度用例；非真实多分片扩容、保留期限或生产容量 |
| E05 | [Broker 装配](../../internal/realtime/centrifuge/valkey/broker.go)、[受管 TLS/IAM 入口 #395](https://github.com/lqepoch/nexvox/pull/395)、[普通 Pub/Sub 正常交接 #335](https://github.com/lqepoch/nexvox/pull/335)、[#384 停旧节点对照](https://github.com/lqepoch/nexvox/issues/384#issuecomment-7671558702) | 原连接在短窗缺帧，新的订阅能收到；不能推导无损、托管 IAM 重认证或 SLO |
| E06 | [真实 JS TLS WSS #195](https://github.com/lqepoch/nexvox/pull/195)；[跨语言 REST #306](https://github.com/lqepoch/nexvox/pull/306)、[SDK CI](../../.github/workflows/sdk-checks.yml) | Node/SDK 测试及 REST 互操作不代表 Unity/UE Editor、IL2CPP、发布构建或者生产网络 |
| E08 | [Session registry](../../internal/app/sessionregistry)、[#399 有界权限复核](https://github.com/lqepoch/nexvox/pull/399)、[`TestAWSEmulatorProtectedIdleRevocation`](../../internal/infrastructure/dynamo/protected_idle_revocation_emulator_test.go) | 256 个主体对照是 15ms 模拟权威点读，非 256 条真实 WSS，也不能证明集群立即吊销 |
| E09 | [日志和指标契约](observability.md)、[正式入口私有 readiness](../../internal/platform/protectedruntime/host.go)、[网关运维说明](../development/receiver-gateway.md) | 悬挂监听或 TCP 可通不能替代 broker、托管授权、App 监控或实际诊断采集验收 |
| E11 | [#410 原生恢复](https://github.com/lqepoch/nexvox/pull/410)、[#411 授权短历史](https://github.com/lqepoch/nexvox/pull/411)、[#413 权威快照](https://github.com/lqepoch/nexvox/pull/413)、[#414 保留连接换代](https://github.com/lqepoch/nexvox/pull/414)；[实机测试入口](../../internal/infrastructure/dynamo/protected_native_recovery_emulator_test.go) 使用签名 AWS Emulator、实际 TLS Valkey、原生 JSON/Protobuf 和固定 Go SDK | World 单路、进程内显式配置；可见性、裁剪与拒绝边界已验证，授权快照去重且同权限热重连不重载；单实例本地 broker 换代时保留原 WSS 但须显式重新订阅，旧位置不能取回新代历史，切换尝试后丢弃已暂存快照与已排队回放；未验证通用公开端点、生产、老数据迁移、Go SDK 跨撤销后新凭证重同步、PRO Gap Repair 或托管故障转移 |
| E12 | [#415](https://github.com/lqepoch/nexvox/pull/415)，[签名二进制测试](../../internal/infrastructure/dynamo/protected_command_emulator_test.go) | 仅 `owned-snapshot-writer-v1`：真 HTTPS 拒绝单独 Cognito token 与被撤销的历史访问，授权后取得一页，原生 WSS 补一条新消息；没有公用端点、历史回填覆盖或生产证据 |
| E13 | [TLS Valkey 原语对照](../../internal/realtime/centrifuge/valkey/shared_position_tls_test.go)；[签名二进制试验](../../internal/infrastructure/dynamo/protected_command_emulator_test.go) | 4 个 WSS/主题，三轮对照位置查询尝试 1 次 vs 4 次；签名快照命令的两条原 WSS 在本地缺口后重新订阅，不收漏帧正文，恢复新消息。未测生产延迟、规模、自动修缝或受管故障转移 |

## 验收契约（按行引用）

| 键 | 既有 owner 与关闭门槛 |
|---|---|
| A01 | #381/#386/#387：正式二进制 + SDK 实机握手；真实 JSON/Protobuf callbacks、TLS 信任/错误路径、慢客户端以及优雅排空。分开报告模拟器、托管部署、1k/10k/30k。 |
| A02 | #381/#383：实际两个 scope 与原套接字、多路订阅和成员变更；负例覆盖异租户/兄弟频道/撤销/错误消息类型，不只检查订阅 ACK。 |
| A03 | #381/#383/#385：typed route/action/actor、可见性与审计有明确线性化点；验证无效/过期/撤销/伪造身份、计划关闭和原连接投递时间窗。禁止任何 wildcard 越权。 |
| A04 | #381/#382/#384/#386：P0 授权恢复。真实官方客户端持 epoch/offset 断线重订；校验有序补齐和去重；覆盖错误 epoch、裁剪、最后帧缺失、重复、权限变更、失败/超时、慢连接、切换中的恢复与授权历史重同步。持久已读不是 broker ack。 |
| A05 | #381/#386/#387：确定真实状态消费者；验证初始快照/差分/状态版本、权限和上游兼容性；只合并明确可替换的状态，不丢聊天、审计、事务或权限事件。 |
| A06 | #381/#383/#386/#387：测量字节与 CPU，验证两端基准丢失、版本和全帧回退；服务端 filter 与恢复组合按固定 pin 限制测试；客户端 tags 不作为保密边界。 |
| A07 | #383：区分 Game 登录、物理连接、频道 presence 和活动/已读；两节点真实连接，断线/撤销/过期/故障、分页/局部不可用、异租户不泄露。禁止无界全局枚举。 |
| A08 | #383/#387：低成本预准入 + 有界增加身份/角色/频道/租户等预算；多 socket 和双节点 adversarial 输入，验证额度、合法请求公平性、authority I/O、故障降级，实测 p99 和拒绝率。 |
| A09 | #382/#385：真实事务、恢复及 replay，持久 checkpoint、租约接管、合法授权、保留期外补偿；覆盖重复/乱序/故障/模糊发布/过期租约。明确仅 broker 接受还是实收。 |
| A10 | #384/#385/#387：保留实际应用与新旧客户端对照，故障时发布决策/交付/缺帧/重复/延时；兼测拓扑、独立命名空间、TLS/IAM、恢复窗口；真实 AWS 要另获批准。 |
| A11 | #385/#387：正式运行的结构化脱敏指标、可信认证、低基数、可用性与演练闭环；区分进程、授权源、broker 投递、SLO 与容量；不持久化消息正文或 token。 |
| A12 | #383/#385/#387：独立运营权限、最小权限、只读与变更分离、分页/预算、全链路审计/保留与撤销测试；任何批量变更严禁跨租户默认放开。 |
| A13 | #387：真实 WSS 的独立压测端；按堆、GC、CPU、P99、帧大小、系统调用与慢端隔离对比，建立开关/撤回条件。不以供应商跑分或短时本地模拟替代验收。 |
| A14 | #381/#382/#385/#386：只有明确开发者用例才接入，新传输/通知/存储各自跑真实客户端/服务；成本与数据出境/合规审批独立，未开功能不宣称兼容。 |
| A15 | #235/#385：许可和交付边界审查；不得引入商业代码、凭证、授权破解或供应商性能承诺。 |
| A16 | #384/#387：先确认 A04。以同物理 broker 与权限域作为共享前置，跨路由/租户、跨 Node/进程、本地多 broker、身份撤销及等待者取消独立测试；用接近真实的重连风暴测 RPC 次数、溢出/错误和 tail latency。不要在应用层复造同一内核功能。 |

### 交付顺序与治理

1. **先做 #381/#382/#383/#384 的安全恢复闭环。** 起步只在有明确可靠性和可见性契约的一种授权频道启用短历史、Position/Epoch/Offset 和原生恢复。将持久历史作为重授权补偿，不允许拿老 epoch 跨成员权限重放。接着只在隔离安全时开启原生 Singleflight/Shared Position，最后评估独立的 bounded Gap Repair。
2. **会话安全和运行容量并行但各自验收。** #383 权威连接/活动、分层配额、精确吊销与可见性；#384 真实故障恢复及分片选择；#387 压测安全、按数据开批处理/Delta；#386 完成真实 UE/Unity；#385 受批真实云角色、边缘、运营面、指标和部署。不要为 OSS 或 PRO 名称建立第二套运行时或抢占当前有价值的存储/权限工作。
3. **每个“必须”行单独补齐本表缺的证据。** 现有 owner 在实现设计评审时补精确路径、所属 PR 与测试、当前配置、CI 或真实观察链接。被架构阻塞时先用最小实验和决策记录，不先写接口空壳。记录“延期/不适用”的业务或成本依据；不以标签充数。
4. **关闭条件。** #235/#380 只有在所有纳入交付的已有任务与阻塞解除，且矩阵可追溯到源码、正式启用、真实客户端/环境验收以及权限负例时才允许关闭；产品范围未达部分不得勾选。对本来应开放但测试受 AWS 授权或引擎资源阻塞的行保持未完成，不能以签名模拟器填成生产通过。

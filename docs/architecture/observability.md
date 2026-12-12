# Observability and operating signals

Diagnostics explain how the process is working; metrics measure fixed outcomes; audit proves specified privileged actions. Their controls, failure policies, and retention are separate. This document defines the integration contract; the presence of a logger package or a local test is not evidence that all modules or a production collector are wired.

诊断日志解释运行状态，指标统计固定结果，审计证明指定特权操作。三者的控制、故障策略和保留周期独立。本文定义接入契约；日志包存在或本地测试通过，不代表所有模块或生产采集器已接入。

## One diagnostic setting per process

Use one process-owned logger, shared by all components. The only verbosity levels are **Off**, **Low** (default), **Medium**, **High**, and **Full**. Each level adds to the previous level; event severity is a separate fixed classification, not a second verbosity filter.

| Level | Additional eligible diagnostics |
| --- | --- |
| Off | None, including lifecycle diagnostics. |
| Low | Essential startup, shutdown and dependency health. |
| Medium | Coarse request declines and work outcomes. |
| High | Retry decisions, state transitions and policy outcomes. |
| Full | All registered boundary diagnostics, including safe step observations. |

Full does not waive sampling, capacity limits or redaction. “Across the codebase” means coverage at meaningful boundaries: startup/readiness/drain, identity/session/admission, membership and channel policy, REST/gRPC/WebSocket, message and moderation workflows, storage/outbox, broker and recovery. It does not mean every code line, frame, heartbeat, user, recipient, retry or payload. Prefer a single owning application or adapter layer per event; pure domain and service packages do not import observability. Do not record the same failure once at each layer.

The shared logger's atomic `SetLevel` affects future calls using that instance. An event already admitted or a write already started may complete; it is not retroactive erasure or synchronization across processes. No per-module setting, public control endpoint or remote override is part of this contract. The shared local host used by `cmd/nexvox --mode local` and `cmd/nexvox-local` reads `NEXVOX_LOG_LEVEL` at startup: absent means Low; an explicitly invalid value fails before serving, with a fixed English error and no input echo. Diagnostics go to stderr; the successful stdout handshake stays one protocol line. This is startup configuration only, not hot reload or proof of wiring in other runtimes. Invalid runtime updates leave the previous level unchanged.

每个进程共享一个原子级别；改动只影响后续调用，不能撤回已准入的日志，也不会跨进程同步。本地命令启动时读取 `NEXVOX_LOG_LEVEL`，未配置默认 Low，无效值拒绝启动且不回显；诊断输出走 stderr，启动握手仍只占 stdout 一行。其他运行入口尚不由此证明已接入。Full 指注册边界的最大覆盖范围，仍受采样、容量及脱敏约束。

The local WebSocket adapter uses the same process-owned queue for one terminal
connection or subscription policy outcome per callback (Medium and above).
It does not record request or topic details, raw SDK messages, or per-delivery
events. It does not turn a policy allow into a claim of connection or delivery.

本地 WebSocket 的连接及订阅准入使用同一个进程队列，从 Medium 起记录每次回调的最终策略结果。日志不包含请求、主题或 SDK 原文，也不将策略允许视为连接或交付已完成。

Local REST send uses the same queue for the selected terminal response at
Medium and above. A 202 result describes an acceptance response, including an
idempotent replay, not message delivery or successful socket writing. A rejected
response does not imply that an already accepted operation was rolled back.
Authentication and concealed/not-visible failures use the same diagnostic reason.

本地 REST 发送共用同一队列，从 Medium 起记录选定的最终响应。202 表示接收响应（含幂等重放），不是投递或网络写入成功。失败响应不意味着已接收的操作被回滚；身份验证与不可见资源统一使用同一个日志原因。

## Records and privacy

Emit one structured JSON object per line. Keys and symbolic values are fixed English ASCII; translate explanatory documentation or comments, not emitted records. Use the typed registry (`time`, `component`, `severity`, `event`, and optional `reason`), with a UTC timestamp and a coarse registered reason in place of any raw error. The core bounds each line at 256 bytes including its newline. Never attach arbitrary data/maps, unreviewed dependency log entries, raw errors or stack traces, URLs/query strings/headers, IPs, credentials, tokens/cookies, user/tenant/channel identifiers, cursors, or message bodies. This applies even in Full, for fixture data, and on failure paths.

Diagnostics may use an explicitly owned stderr or a dedicated collector, not machine stdout. Preserve the local host endpoint stdout, harness JSON reports, split-worker JSON stage protocol and the existing private probe response formats. Do not copy command output or redirect a probe into logs. Escaping alone is not redaction: prefer fields that cannot represent confidential values.

运行记录采用固定英文 ASCII JSON 字段和值，不记录原始错误、凭据、身份标识或内容。诊断输出与工具的机器可读 stdout、子进程控制协议以及探针响应隔离。

## Bounded delivery and operating behavior

- **Producer:** On realtime or request paths, offer a typed event to a bounded, nonblocking queue owned by the process. No sink write, flush, spawn-per-event or serialization on the producer. The core pump currently has one bounded queue with typed counters; it does not reserve priority capacity. Keep limits on records and bytes; reserved priority admission is a separate production qualification item. Filter/summarize hot repetitive outcomes. Never log once per fanout recipient to count deliveries.
- **Worker:** A single owned drain loop serializes writes. The existing synchronous `Emit` primitive belongs in the worker, not business handlers. Sink failure, short write or overflow must not change authorization, dispatch or API results; count loss, never recursively log it, and do not retry each event. A short write may leave an incomplete line: collectors must not interpret it as a complete event. Expose bounded-cardinality counters for queue pressure, drop and sink outcomes independent of that sink.
- **Startup and stop:** Validate settings and sink wiring before admission. After successful startup, a diagnostic sink outage degrades diagnostics, not business readiness by itself. On graceful stop, stop accepting new diagnostic work and drain only within a configured deadline, counting abandoned records without claiming they reached the sink. An arbitrary blocking `io.Writer` gives no cancellation guarantee; use a deadline-aware or cancel-safe adapter for a bounded shutdown claim. Do not use an unbounded background goroutine to simulate a write timeout.
- **Audit:** Off has no effect on audit, metrics, or health. A mutation that requires audit must commit its approved audit envelope with authority state and replay receipt, or fail without a partial mutation. Audit storage is access-controlled and governed by separate policy, not copied into diagnostic output. A collector error after commit does not roll back state; replay by immutable event identity without creating duplicate audit facts.

请求和实时回调不等待日志输出。队列满或输出故障时统计损失，不能更改业务判断，也不能伪造送达。任意阻塞写入不保证可取消。必需审计则必须与状态和重放回执原子提交，不受 Off 影响。

A panic specifically inside the diagnostic writer's Write call is counted as a fixed sink failure. Its value is not rendered or retried, and later queued records can still drain. This does not retract partial bytes already written or interrupt a blocked writer; business/application panics are not caught by this boundary.

诊断目的地的 Write 自身触发 panic 时，仅统计固定的输出故障，不回显或重试；后续排队日志仍可处理。已经写出的部分数据无法撤回，阻塞写入无法强行结束；业务层 panic 不在捕获范围内。

The existing private loopback `/metrics` endpoint in `nexvox-local` exposes
three fixed diagnostic counter families from the same pump. Filtering by
verbosity is intentional (`nexvox_diagnostic_filtered_total`). Events discarded
before a sink write attempt use fixed reasons (`nexvox_diagnostic_discards_total`:
`overflow`, `closed`, `invalid`, `shutdown`). Unsuccessful write attempts use
`nexvox_diagnostic_sink_failures_total`; a short or panicking writer may have
emitted partial bytes. The counters are process-local snapshots, not a single
atomic view across series. There is no final scrape guarantee after the listener
stops and no new listener, readiness dependency or log setting.

本地私有 `/metrics` 从同一个日志泵读取固定计数，分别表示按档位主动过滤、尝试写入前丢弃和写入失败。写入失败可能已经产生部分输出。不同计数不会作为一个原子快照，监听关闭后不保证还能读取最终结果。

## Rollout and evidence

- **Development and CI:** Use Low by default; temporarily raise one local process for bounded synthetic debugging. Test nested level matrix and concurrent switching, line size and ASCII schema, no sensitive data under errors, invalid startup without echo, and unchanged machine stdout/probe responses.
- **Production qualification:** Keep Low initially; increase detail only within measured cost/privacy and load budgets. Before claiming readiness, test saturation and stalled sinks over owned synthetic connections, confirm independent communication progress, exact loss accounting and bounded cancellation, and verify audit replay and metrics under Off. Capture actual mode/versions/topology and sink failure conditions; a passing CI test is not capacity or managed-collector evidence. Enable external exporters such as CloudWatch only when approved.
- **Independent signals:** Use low-cardinality counters/histograms and payload-free sampled traces; credentials and identity/message identifiers are not labels. Distinguish accepted, persisted, published, delivered and read by actual witness. Track connections, coarse auth denials, queue pressure, backlog age, recovery misses, invalidation age and adapter failures. Monitor socket reachability and authorized end-to-end message delivery separately; report latency distributions, not just means.

开发、CI 和生产默认 Low。上线前用有界合成流量核查切换、隐私、丢弃、退出和审计；测试结果仅代表实测环境，不能替代生产容量或托管采集验收。

## Dispatch depth without per-recipient logging

The local dispatcher uses the same process pump as REST and WebSocket. It offers at most two diagnostics per poll: High reports the first
timely confirmed retry disposition; Full also reports the first validated
claim. A retry disposition may exhaust a job, so this is not proof of future
scheduling. A claim is not proof of publish or delivery. Idle polls emit
neither record. Both use fixed event names with no identifiers or recipient
data.

调度每次轮询最多提供两条诊断：High 记录首个及时确认的重试处置；Full 另记录第一个通过验证的认领。重试处置可能耗尽任务，不代表已安排重试；认领不代表发布或送达。空轮询不记录。

## Opt-in composition and adapter evidence

See the [diagnostic coverage matrix](diagnostic-coverage.md) for event floors, owners, evidence and remaining gaps.

- **Session revocation:** The application owner may record one High-level state signal after this call confirms its own generation advance. Reading a newer generation after a lost response does not prove ownership. A confirmed advance does not imply local socket closure or cluster-wide completion. Verified against a local authority fixture without provider activation.
- **Membership:** The application composer may report one timely confirmed update result, not a durability guarantee. Denied, stale, canceled and uncertain updates stay silent; no identities, revisions or membership details are emitted. Verified on real JSON and Protobuf loopback with a fixture authority, not a mounted production membership API.
- **History:** REST and gRPC use one application outcome after transport admission, not two transport-level records. Concealed and denied history share the same reason. A foreign request rejected before composition emits no history application event. Verified on real local REST/gRPC with an owned policy fixture, not a mounted production history endpoint.
- **DynamoDB:** The append adapter reports a confirmed receipt (including an exact replay) or a definitive conflict. Uncertain, corrupt and deferred results are not evidence of failure or success and are not labeled as either. Verified with the pinned DynamoDB Local emulator; this does not enable AWS traffic or SDK logging.
- **Valkey:** The opt-in shard initializer can report a fixed Low-level initialization failure after the native constructor returns an error. Success does not prove ongoing health. Verified against pinned Valkey 9.2.2 on protected loopback, with no credentials or endpoint in the record.
- **GameLift:** The application adapter may use the caller's same pump for local ready, clean stop and coarse lifecycle failures. A lifecycle failure is not proof of a provider outage. Native SDK logs, callbacks, and separate process-level sinks are not controlled by this option; no native provider readiness is claimed. Verified offline with an injected SDK fake.

Each outcome is emitted only after reaching the stated semantic boundary. A panic that does not return normally cannot be reported as successful. None of these adapters is automatically mounted by the local host.

上述历史、DynamoDB 写入和 GameLift 生命周期均按装配层明确注入，复用同一进程日志泵；不会自动挂载到本地服务。证据分别来自本地真实协议、官方本地模拟器和 SDK 替身，不等于云上运行验收；无正常返回的 panic 不记录成功。

## Regression checks

- `go test ./tests/architecture/loggingguard` checks common direct console and logging bypasses in local runtime Go source. It is not a dataflow analysis and does not verify third-party SDK logging.
- `go test ./tools/realtime-load -run '^TestLoopbackSDKFanoutThroughDiagnosticLevels$'` checks Off, Low and Full against the same 32-peer owned loopback workload. It checks exact deliveries and fixed record counts, not production capacity or sink latency. Benchmark CLI behavior and its machine-readable output remain unchanged.
- `go test -run '^$' -bench '^BenchmarkPumpOffer$' -benchmem -cpu 1,4 -count 5 ./internal/observability/logging` measures synthetic producer-side offer cost for Low-filtered and Full-overflow paths. Report the Go version, hardware, concurrency and repeated range. It does not measure successful sink writes, service throughput or concurrent client capacity.

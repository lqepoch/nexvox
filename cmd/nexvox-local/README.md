# nexvox-local: synthetic development host

Run a local shared-channel REST send and Centrifuge WebSocket session. It is **not** the production server: all acceptance/outbox state is volatile, there is no real identity or durable provider, and there are no history or admin endpoints. The fixture authorizes at most one exact tenant/world/channel and one actor, with explicit send/subscribe flags. Its local token expires 30 minutes after startup. Do not expose this host through a proxy, tunnel, or port forward.

运行本地共享频道的 REST 发送及 Centrifuge WebSocket。不是生产服务：接收与发件箱仅在内存中，不接入真实身份或持久化服务，也不开放历史与管理端点。测试文件只授权一个精确租户、世界、频道及主体，并明确区分发送和订阅。启动 30 分钟后令牌到期。不要通过代理、隧道或端口转发公开此主机。

On Linux or macOS, create an owner-only synthetic fixture locally. This example does not print the token:

```sh
umask 077
fixture=$(mktemp)
python3 - "$fixture" <<'PY'
import json, secrets, sys
with open(sys.argv[1], "w") as f:
    json.dump({
        "syntheticBearer": "nexvox-local-test-" + secrets.token_urlsafe(32),
        "tenant": "test-tenant", "world": "test-world", "channel": "test-chat",
        "actor": "test-actor", "allowSend": True, "allowSubscribe": True,
    }, f)
PY
go run ./cmd/nexvox-local --fixture "$fixture" --bind 127.0.0.1:0
```

The command prints only the selected origin on stdout. Use the fixture bearer from your local client for POST `/v1/tenants/test-tenant/worlds/test-world/channels/test-chat/messages` with an `Idempotency-Key` and JSON `body`; the WebSocket is at `/connection/websocket`, topic `world:test-tenant:test-world:test-chat`. For IPv6 use the exact bind `'[::1]:0'`. A fixed literal port is optional. The process accepts only matching Host headers and no forwarding headers. It does not print or delete your fixture. Remove it yourself after stopping the process.

命令只在标准输出中打印实际监听地址。使用本地客户端读取模拟 Bearer；向上述路径 POST 时提供 `Idempotency-Key` 和 JSON `body`。WebSocket 地址及主题如上。IPv6 必须使用准确的 `'[::1]:0'`，也可指定固定字面端口。服务只接受与监听地址相符的 Host，不接收转发标头。命令不会打印或删除测试文件，停止后由调用方自行清理。

Ctrl-C or SIGTERM stops admission, bounded dispatch, and active sockets. The local process is not a durability mechanism; queued records may be lost on exit. `go test ./internal/platform/devhost` builds and starts the actual executable for a real loopback send, replay, WebSocket and signal smoke test. Platforms without verified owner-only regular-file checks fail closed.

Ctrl-C 或 SIGTERM 停止准入、有界调度及活动套接字。此本地进程不提供持久化，退出时可能丢弃待发送记录。`go test ./internal/platform/devhost` 构建并启动实际二进制，执行真实回环发送、重放、WebSocket 及信号冒烟测试。无法核验仅属主可访问常规文件的平台一律拒绝运行。

The optional `NEXVOX_LOG_LEVEL` selects `Off`, `Low`, `Medium`, `High`, or
`Full` (ASCII case-insensitive, default `Low` when unset). Invalid values,
including an explicitly empty value, fail before binding without echoing the
value. Diagnostic JSON goes to stderr, never to the stdout origin handshake.
`Off` suppresses diagnostic records, not fixed CLI error messages or metrics.
The local host emits lifecycle records. At Medium and above, the same switch
also enables fixed WebSocket connection/subscription admission outcomes and
REST send response outcomes. An admission record is a policy result, not proof
of a socket handshake. A REST acceptance record is not proof of response
delivery, message delivery, or durability. Even `Full` never prints credentials, payloads, identities,
addresses, or raw errors. The bounded best-effort queue can drop records, and
shutdown stops waiting for diagnostics after a separate short deadline.

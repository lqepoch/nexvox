# 50,000 logical users, no network connections

```sh
go run -mod=readonly ./tools/realtime-simulation
go test -mod=readonly -race ./tools/realtime-simulation
```

A fixed offline model assigns 50,000 identities to 16 shards and four tenants
(35,000 / 5,000 / 5,000 / 5,000). Each user joins one of 64 regular channels in
its tenant; room assignment rotates between blocks so regular channels span
all shards. 30,000 users in the first tenant also join one hot channel. Same
channel names in different tenants use different typed route keys. The model
executes one publication per regular channel plus 30 on the hot channel,
reconciling each logical delivery against a separate reference derived from
fixed global user ranges, shard ownership, and inverse room rotation. Negative
fixtures replace a recipient with a foreign-tenant user in the same shard
without changing cardinality, and separately inject a drop and duplicate.
The 256-byte payload and its delivery-byte totals are accounting inputs, not
allocated wire bytes or measured throughput.

本地离线模型分配 50,000 个逻辑用户至 16 个分片与四个租户，验证 257 个频道的
逻辑扇出。它不建立 WebSocket、不使用真实中间件，也不模拟真实速率或测量延迟。
本结果不证明真实 50,000 并发连接、生产吞吐或任何负载等级通过。

# Witnessed L1 loopback sample / L1 回环预热实测

One run against [PR #75](https://github.com/lqepoch/nexvox/pull/75) head
`d3e5bcde9f64ff6a6396682f7702b1d0619aec17f6209b018075294813643280`, tree
`6fce5b32ac372de6acac6672a21a85d32dea37a5a755d1375ad9fb2fdbe37ac8`. Both Git
identities were checked before running the unchanged [loopback runner](../../tools/realtime-load/README.md).
仅执行一次，运行前核验 PR #75 提交及源码树；未修改回环测试器。

```sh
go build -mod=readonly -o /tmp/nexvox-warmup-l1 ./tools/realtime-load
timeout --signal=INT --kill-after=2s 55s /tmp/nexvox-warmup-l1 \
  -connections=1000 -rooms=8 -rate=20 -duration=8s -setup-workers=32
```

Linux/amd64, 9 logical CPUs, Go 1.27.5, Centrifuge 0.40.1 and stock Go SDK 0.13.0.
Same process, ephemeral IPv4 loopback, JSON WebSocket, in-memory broker, no TLS.
Preflight: 9,305,076 KiB host memory available, soft FD limit 16,384 versus the
2,256 profile requirement, 208 allocated system FDs versus a 1,017,928 system-wide limit at build
preflight, and no heavy process observed. The 1-minute load was 0.10 before and
0.08 after. Cgroup limits were not visible; host memory is not a container
guarantee. No system limits were changed.
Linux/amd64，9 个逻辑 CPU；同进程 IPv4 临时回环端口，使用 JSON WebSocket、
内存中间件，无 TLS。预检通过文件描述符及主机内存检查，未发现重负载竞争任务，
但无法读取 cgroup 限额，不能把主机可用内存视为容器保障。未调整系统限制。

| Check / 核验 | Observed / 实测 |
|---|---:|
| Connected and reconciled peers / 已连接并核对客户端 | 1,000 / 1,000 |
| Separate readiness warmups / 独立预热 | 8 publications, 1,000 witnesses, 26.496 ms |
| Numbered timed publications / 编号计时发布 | 160 (20/s total across 8 rooms), 160 publish-call samples |
| Unique / expected timed deliveries / 唯一计时投递、期望值 | 20,000 / 20,000 |
| Missing / duplicate / unexpected / SDK errors / timeouts / 缺失、重复、异常、SDK 错误、超时 | 0 / 0 / 0 / 0 / 0 |
| Setup / measured delivery window / wall time / 建连、投递窗口、总耗时 | 197.483 ms / 7,979.475 ms / 8.271 s |
| Observed delivery rate / 实测投递速率 | 2,506.43/s |
| Maximum scheduling lag / 最大调度延迟 | 1.825 ms |

| Local timing / 本地耗时 (ms) | p50 | p95 | p99 | Max / 最大 |
|---|---:|---:|---:|---:|
| Publish call, including encoding / 发布调用（含编码） | 0.302 | 0.742 | 2.411 | 3.975 |
| Publish start → callback / 发布开始到回调 | 1.797 | 3.156 | 4.598 | 14.335 |
| Scheduled time → callback / 计划时刻到回调 | 2.406 | 3.994 | 5.503 | 14.871 |

Room warmups and terminal markers are excluded from timed publication, delivery
and latency counts. Publish-call timing is not a durable acceptance or delivery
acknowledgement. Exit status was zero. This is one local sample, not a
repeatability, production or 10,000-client certification; no hot-room, soak,
TLS or Valkey load was measured. Conditions differed from the earlier contended
sample, so the latency difference cannot be attributed to code alone.
预热与结束标记均不计入正式发布、投递与延迟统计。发布调用耗时不等于持久化
接收或投递确认。命令成功退出。单次本地结果不能证明可重复性、生产能力或
万连接指标；未测热点房间、长时间稳定性、TLS 或 Valkey 负载。与此前主机
有竞争的样本条件不同，不能把延迟差异单独归因于代码。

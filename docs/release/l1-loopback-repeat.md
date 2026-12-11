# L1 longer loopback sample

On main `f5dcdd7bf5c21753f90ead107801b46714a379f07d200d1f60895e6ed72085c5`, the unchanged [bounded realtime runner](../../tools/realtime-load/README.md) held **1,000 authenticated subscriptions for an 8-second offered window**, up from the earlier 3-second samples. This is one new completed sample, not a repeatability or deployment certificate. The host was contended, so no additional runs were started.

```sh
go build -mod=readonly -o ./l1-local-evidence ./tools/realtime-load
timeout --signal=INT --kill-after=2s 55s ./l1-local-evidence \
  -connections=1000 -rooms=8 -rate=20 -duration=8s -setup-workers=32
```

Linux 6.18.64 amd64, 9 runtime logical CPUs, 16,384 soft open-file limit, about 9.73 GiB visible host memory and 7.47 GiB available before the build. Cgroup quota and memory headroom were not visible; host memory is not a container guarantee. The runner used Go 1.27.5, Centrifuge v0.40.1, Go SDK v0.13.0, same process on ephemeral IPv4 loopback, in-memory broker and JSON WebSockets without TLS. One-minute system load was 13.38 immediately before the run and 16.27 after it; this is not an attribution of latency to a specific source. No remote targets, changed system limits, or concurrent workload runs.

| Metric | Observed |
|---|---:|
| Connected / reconciled | 1,000 / 1,000 |
| Rooms / successful publications | 8 / 160 |
| Unique / expected data deliveries | 20,000 / 20,000 |
| Missing / duplicate / unexpected / SDK errors | 0 / 0 / 0 / 0 |
| Setup / measured delivery window / wall time | 1,045.47 ms / 8,020.73 ms / 9.270 s |
| Observed delivery rate | 2,493.54/s |
| Max scheduling lag | 55.41 ms |

No timeout occurred (runner and outer command exited successfully). Publication rate was 20/s total, spread across the rooms; terminal markers are not included.

| Callback latency (ms) | p50 | p95 | p99 | max |
|---|---:|---:|---:|---:|
| Scheduled send → callback | 6.24 | 31.39 | 99.81 | 178.94 |
| Publish start → callback | 4.15 | 24.76 | 99.30 | 123.53 |

For comparison, the [two earlier 3-second samples](../../tools/realtime-load/README.md) at 1,000 clients, 8 rooms and 20/s each reconciled 7,500/7,500; their scheduled-send p50/p95/p99 ranged 2.58–3.11 / 7.65–40.98 / 28.73–71.52 ms. Those are separate runs with a shorter offered window, not additional 8-second repeats or a pooled distribution. In an independently budgeted quiet environment, repeat this exact profile at least twice sequentially with the same checks before drawing conclusions about repeatability. This does not measure L2, a large hot room, TLS, Valkey, a separate load generator, deployed capacity or the 72-hour soak.

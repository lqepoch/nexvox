# Application broker cold restart

```sh
NEXVOX_VALKEY_SERVER=/absolute/path/to/valkey-server \
  go test -mod=readonly -race -v ./tests/integration/broker -count=10 -timeout=75s
```

This opt-in test uses a checksum-verified official local Valkey executable, an ephemeral IPv4 loopback TCP port and a synthetic random password. It starts two unchanged standalone application hosts and two tenant-isolated WebSocket clients. It confirms healthy cross-node delivery, kills the owned broker process, requires a publish error during the outage (no in-memory fallback), then starts Valkey again at the same address with a different empty temporary directory and snapshots/AOF disabled.

On restart it checks actual trusted fanout to a WebSocket that stayed open, then opens a fresh authenticated WebSocket for the other tenant. Same local channel aliases remain tenant-bound; wrong-tenant subscriptions and unexpected, old, or rejected events are not accepted up to the final trusted markers. The fresh client asks to recover with stale epoch/offset; the application returns no recovery capability and no replay. That is the deployed application contract with history disabled, **not proof that a history-enabled path rejects a mismatched epoch**.

Observed in 10 race-enabled local runs with Valkey 9.2.2, Centrifuge 0.40.1, Go 1.27.5 and Linux/amd64:

| Observation | Min–max |
|---|---:|
| Broker stop initiated → first rejected write returned | 1.20–13.73 ms |
| Restart initiated → Valkey readiness log | 8.99–34.07 ms |
| Restart initiated → existing client's first confirmed cross-node delivery | 262.92–513.62 ms |
| Fresh WebSocket dial → authorized subscription response (after fanout resumed) | 2.27–48.43 ms |

The existing-client observation uses bounded 125 ms spaced probes, so it includes probe cadence; it is not an outage SLO. Persistence, data recovery, durable outbox catch-up, TLS, managed broker failover, and RPO/RTO are **not** measured.

## Bidirectional reattachment after cold restart

The extended fixture keeps one authorized socket open on each application
host, using distinct tenant-scoped channels. After process replacement each
host must receive a uniquely marked probe **published from the opposite host**
through its original WebSocket subscription. The directions have separate
bounded retries; the test does not assume both broker connections reattach
simultaneously. It still rejects publication during the outage and does not
claim replay.

In 8 race-enabled runs on the same local software versions, restart request
to confirmed cross-node delivery was **267.54–402.38 ms forward** and
**270.31–427.76 ms reverse**. The reverse probe starts after the forward
probe succeeds, so these are ordered readiness observations with retry
cadence, not independent latency measurements or a failover SLO.

# Bounded realtime load runner

This command builds a standalone policy-gated Centrifuge host on an OS-assigned `127.0.0.1` port and uses the official Centrifuge Go SDK over real JSON WebSockets. It does not accept a destination, use proxies, authorize external dials, or deploy anything. Each SDK client uses a unique synthetic identity, subscribes to one room, and accounts for a known set of publications. Any missing, duplicate, misrouted, malformed, or timed-out delivery fails the run. An in-band terminal marker reconciles each connection's sequence set; marker deliveries are not counted.

```sh
go run -mod=readonly ./tools/realtime-load -connections=512 -rooms=8 -rate=16 -duration=2s -setup-workers=32
go run -mod=readonly ./tools/realtime-load -connections=1000 -rooms=8 -rate=20 -duration=3s -setup-workers=32
go test -mod=readonly -race ./tools/realtime-load -count=5 -timeout=30s
```

`-rate` sets total publications per second, not the rate per room. Publications go to rooms round-robin. Caps: 10,000 connections, 64 rooms and setup workers, 100 publications/s, a 1–10 s offered window, and 250,000 expected data deliveries. There is a 35 s setup budget and 5 s reconciliation budget; Ctrl-C cancels the run. Linux/macOS preflight requires at least two file descriptors per peer plus a 256-descriptor reserve; other platforms cap at 1,000 peers. It never changes system limits.

The optional `publish_call_ms` summary (sample count, p50/p95/p99/max)
times the successful local trusted publish calls, including payload encoding,
separately from subscriber callback timing. It excludes terminal markers and
failed calls, so its sample count tracks `successful_publications`, including
partial failed runs when at least one call succeeded. This is not a REST
acceptance, durable write or delivery acknowledgement latency. The app uses a
live, in-memory broker for this scenario.

Before timed data starts, every peer must witness a run-keyed synthetic warmup
marker from its own room. This fences server subscription setup beyond the SDK
subscribe acknowledgement. Warmup is separately reported and excluded from
publish-call, callback, delivery and rate statistics. The runner retries only
incomplete rooms (at most five attempts) with 125 ms between rounds, capped at two
seconds within the existing setup budget. Failure to witness every peer aborts
before timed publication. Late exact markers from issued attempts are ignored;
foreign, cross-room or malformed markers are errors.

## Observed on Dot Cloud

Linux 6.18.64 amd64, 9 logical CPUs visible, about 9.7 GiB system memory visible, 16,384 soft open-file limit; Go 1.27.5; Centrifuge server v0.40.1; SDK v0.13.0. Client and server shared one process and the loopback interface. One final non-race run per row with 32 setup workers, 8 rooms, JSON, in-memory broker and no TLS.

| Profile | Established | Offered publisher rate × duration | Publications | Unique / expected | Setup | Delivery window | Observed deliveries/s |
|---|---:|---:|---:|---:|---:|---:|---:|
| Ramp | 512 | 16/s × 2 s | 32 | 2,048 / 2,048 | 127.10 ms | 1.951 s | 1,049.71 |
| L1 connection-count check | 1,000 | 20/s × 3 s | 60 | 7,500 / 7,500 | 214.58 ms | 2.977 s | 2,519.70 |

Both rows had zero missing, duplicate, unexpected, SDK-error, or timeout outcomes. The actual delivery window starts at the first target send time and ends at completed reconciliation; published test slots are scheduled from zero, so measured windows can be under the offered duration.

| Profile | Scheduled send → callback p50 / p95 / p99 / max | Publish start → callback p50 / p95 / p99 / max | Max scheduling lag |
|---|---|---|---:|
| 512 | 1.97 / 6.25 / 12.96 / 13.51 ms | 1.30 / 5.43 / 12.66 / 13.20 ms | 1.39 ms |
| 1,000 | 2.58 / 7.65 / 28.73 / 31.75 ms | 1.96 / 6.57 / 24.94 / 27.96 ms | 3.79 ms |

On this host, `-connections=10000 -rooms=64 -rate=32 -duration=2s -setup-workers=32` was rejected before listener startup: the single-process plan needed 20,256 open descriptors, above the 16,384 limit. **L2 was not run.** The 1,000-connection run checks that connection count for this short local profile only. Do not extrapolate it to production performance, L1 deployment certification, other load tiers, TLS, Valkey, an independent load-generator host, the 30k-player hot room, or the 72-hour soak.

A second, separately executed run of the 1,000-client profile after integrating
the policy-gated Valkey composition (with the in-memory broker still selected)
again produced 7,500/7,500 unique data deliveries with zero missing, duplicate,
unexpected, SDK-error, or timeout outcomes. The latency was not stable across
the two samples: this second run recorded scheduled-send-to-callback p50 3.11 ms,
p95 40.98 ms, p99 71.52 ms and max 90.65 ms. Maximum scheduling lag reached
51.36 ms. Record this variation rather than using the earlier p99 as a target or
assuming the cause of the lag.

## Opt-in local Valkey comparison fixture

On Linux/amd64, pass the absolute path to the official Valkey 9.2.2
`valkey-9.2.2-jammy-x86_64.tar.gz` release archive. The checked-in
[SHA-256 manifest](testdata/valkey-9.2.2-jammy-x86_64.tar.gz.sha256) pins the
whole published archive. The fixture verifies a private copy before extracting
only the expected regular `bin/valkey-server` member; it never downloads or
executes the supplied file directly. One bounded archive verification feeds
three sequential samples, each with a fresh broker process. Verification is
not part of the benchmark clock.

```sh
NEXVOX_LOAD_VALKEY_ARCHIVE=/absolute/path/to/valkey-9.2.2-jammy-x86_64.tar.gz \
  go test -mod=readonly -race -v ./tools/realtime-load -run '^TestMeasureLocalValkey$' -count=1 -timeout=70s
```

This uses the same peer warmup and exact reconciliation, but with an owned
native Valkey process on an ephemeral IPv4 loopback port and one app node. The
separate opt-in fixture is fixed to 32 peers, four rooms and one second; the
regular command and its caps are unchanged. The broker address and ephemeral
synthetic password are generated internally, not supplied by the operator.
No Valkey persistence, multi-node capacity, existing endpoints, TLS, or
deployed performance is measured.

## Separate-process formal World calibration (Linux)

```sh
NEXVOX_LOCAL_WORLD_SPLIT_CALIBRATION=1 \
  go test -mod=readonly -race -v ./internal/platform/devhost \
  -run '^TestActualNexVoxWorldSeparateGenerator$' -count=1 -timeout=75s
```

This separate opt-in runs a real `cmd/nexvox --mode local` process and an
official Go SDK generator in a different process. The coordinator starts and
owns both processes. The only listener is literal IPv4 loopback with a Linux
process/socket ownership check; the worker receives the endpoint and synthetic
fixture capability through private inherited pipes. No destination can be
supplied through a command-line option. Both run on the same machine.

The fixed scenario uses 32 sockets, one synthetic identity, eight authorized
World REST broadcasts and 256 expected data callbacks. It requires every
socket to witness a warmup and reconciles exact publication IDs and bodies
through a terminal marker. Warmup and terminal are excluded from the data
count. It records separate process observations, not peak FDs or hardware
allocation. The coordinator's time includes report IPC; the worker's elapsed
time comes from its own clock. Do not compare them as delivery latency or
treat this as a 10,000-connection test, a networked generator host, WSS,
Valkey or production evidence.

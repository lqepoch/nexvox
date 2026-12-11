# Split-process realtime proof

```sh
go test -mod=readonly -race ./tools/realtime-shards -count=5 -timeout=60s
NEXVOX_LOCAL_SHARD_PROFILE=2,256,4,8,32 go test -mod=readonly -v ./tools/realtime-shards -run '^TestSplitProcessLoopback$' -count=1 -timeout=35s
NEXVOX_LOCAL_SHARD_PROFILE=4,250,4,8,32 go test -mod=readonly -v ./tools/realtime-shards -run '^TestSplitProcessLoopback$' -count=1 -timeout=35s
```

The optional profile is `workers,peers_per_worker,rooms_per_worker,events_per_room,total_publications_per_second`. No profile runs the fast unpaced 2 × 8-peer test. Work is hard-capped at four workers, 1,000 peers total, eight rooms per worker, 64 events per room, 256 total data publications, 100 total publications/s, and a 10-second offered window. The profile is validated before any sockets are created. The 1,000-client cap is deliberate; this is not a route to L2 without separate capacity gates.

The Linux coordinator starts the policy-gated Centrifuge server on an ephemeral IPv4 loopback listener. Each child discovers the owned address through an inherited listener descriptor and immediately closes that copy. No destination input, proxies, existing broker, or public listener is permitted. Each child receives its own capability via bounded stdin and binds a distinct synthetic identity per peer. Child PID and subscription acknowledgments must match before warmup. Every socket then witnesses one independently keyed, shard/room-scoped warmup before the measured clock starts. Each worker reports exact per-room witness counts separately; unconfirmed or wrong-scope warmup stops the run within a shared three-second warmup budget that starts after all workers subscribe. One warmup per room is excluded from measured publications, reconciliation and timing. Each peer verifies wrong-tenant subscription denial and reconciles its exact expected publications through a terminal marker. The coordinator checks totals independently for every room, including uneven room assignments. Workers use the pinned stock Centrifuge codecs and Gorilla WebSockets, not a standalone Go SDK process.

The FD preflight charges accepted sockets to the coordinator and outbound sockets to each worker. It checks the measured per-process soft limit and an explicit aggregate budget of 2,304 estimated FDs including reserves. That aggregate is a test budget, not an inferred host-wide limit. No limits are changed. Coordinator and worker timeouts bound startup and collection; cancellation terminates children.

## Observed locally

Non-race runs, Linux/amd64 (9 logical CPUs and about 9.7 GiB memory visible); Go 1.27.5, Centrifuge 0.40.1, one local server and separate generator processes on the same machine, in-memory broker, JSON, no TLS. Soft FD limit: 16,384.

| Clients (workers × peers) | Rooms | Data publishes / offered window | Deliveries | Setup | Reconciliation | Observed deliveries/s | Est. FD server / each worker / aggregate |
|---|---:|---:|---:|---:|---:|---:|---:|
| 512 (2 × 256) | 8 | 64 / 2 s at 32/s | 4,096 / 4,096 | 281.66 ms | 1.974 s | 2,074.62 | 550 / 288 / 1,126 |
| 1,000 (4 × 250) | 16 | 128 / 4 s at 32/s | 8,000 / 8,000 | 375.09 ms | 3.983 s | 2,008.39 | 1,044 / 282 / 2,172 |

These historical runs predate the separate witnessed-warmup phase. Both runs reconciled every socket with no missing, duplicate, foreign, or timeout outcomes. Counts exclude terminal markers. Reconciliation time is the coordinator's monotonic duration from first scheduled publication to the last worker result, not per-delivery latency. The 1,000-client row validates that connection count only for this paced synthetic local profile. L2/10,000, sustained duration, independent machines, TLS, Valkey, large hot-room traffic, and production capacity were not measured.

## Opt-in per-process calibration observations

```sh
NEXVOX_LOCAL_SHARD_RESOURCE_EVIDENCE=1 NEXVOX_LOCAL_SHARD_PROFILE=2,16,3,4,24 \
  go test -mod=readonly -v ./tools/realtime-shards -run '^TestSplitProcessLoopback$' -count=1 -timeout=35s
```

Each owned worker samples itself before its `warmed` report and again
after its own `done` report, emitting the second snapshot in a separate
PID-checked resource report. The coordinator samples before its measured
clock and freezes its own aggregate elapsed time after collecting all
`done` reports, **before** its second sample or resource-report collection.
An early worker's post-`done` sampling can still contend with another worker
or the coordinator inside aggregate reconciliation. The snapshots bracket
individual process work, not a synchronized host interval. This opt-in
calibration is not an overhead-free timing comparison with ordinary runs.

CPU values are user/system process-time deltas in microseconds (not quota
or host load). Current RSS and process-lifetime peak RSS are in KiB; peak
includes startup and is not reset for the timed phase. Current RSS comes
from `/proc/self/status` and lifetime peak from Linux `getrusage`; different
accounting and sampling instants mean they need not order or match. FD
counts exclude the observation descriptor and are neither peaks nor
simultaneous across processes. Only the pre-measurement sample must include
the live-peer lower bound; workers may exit and connections may close before
the final sample, so a lower final FD count is valid. Missing or inconsistent snapshots fail the
opt-in evidence run instead of fabricating a zero result. Ordinary runs
do not sample resources.

This does not change the peer, room, publication, duration or FD caps. It
does not establish cgroup headroom, isolated generator saturation, memory
attribution across shared pages, or L2 capacity.

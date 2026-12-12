# Realtime L2 resource preflight (Linux, estimates only)

This command reads local runtime, rlimit, kernel and cgroup telemetry. It creates no sockets, processes, credentials, or load and never changes limits. Its scope is the coordinator-plus-local-workers topology from [realtime-shards](../realtime-shards/README.md); the actual runner remains capped at 1,000. On Linux builds the probe has a two-second observation budget. Unknown or insufficient data return exit 2; a passing report says only `estimate-fits-not-authorized`.

```sh
go test -mod=readonly -race ./tools/realtime-capacity
# Calculator example only: replace these numbers with evidence from this topology.
go run -mod=readonly ./tools/realtime-capacity -peers 10000 -workers 8 \
  -per-peer-kib 256 -per-worker-mib 32 -coordinator-mib 128 -cpu-milli 4500
```

It charges the accept FD to the coordinator and the outbound FD to each worker; it includes fixed FD reserves, an explicit port reserve for churn/background use, and a conservative OS-task reserve. Budgets include current system FD allocation, apparent host available memory, cgroup v2 memory/CPU/tasks at visible ancestors, runtime CPU and the Linux ephemeral range minus reserved ranges. It keeps a 25% margin on shared resources. The port budget subtracts distinct local TCP ports currently in use in the
calling network namespace, including TIME_WAIT and conservatively counting
both IPv4 and IPv6. Reserved or duplicated ports are not subtracted twice.
Only aggregate counts are shown. Missing, malformed, oversized or canceled
telemetry for either address family blocks the estimate instead of assuming
zero occupied ports. This is an instantaneous, non-atomic snapshot, not a
socket reservation or a promise of continued availability. Host headroom is shared, and a cgroup namespace can hide outer constraints; an independently verified isolation/allocation remains mandatory. No CPU/memory calibration values are supplied by default.

Before changing the separate runner cap: obtain approved isolated hosts/budgets and verify visible cgroup ancestry and independent coordinator/generator resource ownership, including measured baseline/open FDs, peak RSS/cgroup pressure, socket churn/TIME_WAIT and port availability, CPU quota/throttling and PID/thread accounting (replace the task allowance if profiling requires it). Calibrate with 128→512→1,000, at least three runs each, use fixed overhead plus worst observed per-peer slope and isolate generator saturation from server cost. Publish command, versions, topology, sample counts, and remaining headroom. Require independent source readiness from every worker and the coordinator, exact reconciliation, no wrong-tenant receives, and no missing/duplicate delivery or stranded work. Set and test separate startup, publish, collection and teardown deadlines before each run. Only after those gates may a separately reviewed runner/environment consider 2,000→5,000→10,000, stopping on limit/pressure, lag/error or incomplete teardown; no L2 run, production concurrency or throughput is asserted here.

`Resources.CgroupV2` diagnoses topology and fixed-name controller files
observed absent at the visible mount root versus below it (leaf or intermediate
ancestor). Linux defines several of these files only on non-root cgroups; a
visible mount root can also be namespace-relative. An absent root file does
not prove a host-root topology or unlimited resources; unreadable/malformed
files are not reported as absent. These observations never change readiness.

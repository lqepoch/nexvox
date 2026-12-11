# Offline L1 report consistency check

```sh
go test -mod=readonly -race ./tools/realtime-report
go run -mod=readonly ./tools/realtime-report < report.json
```

This accepts the current warmup-aware Linux/amd64 JSON report from the existing
same-process in-memory IPv4 loopback runner, up to 1,000 peers. It requires
explicit counters, disallows ambiguous or extra fields, checks the pinned
Centrifuge server/client versions and reported minimum FD limit, and recomputes
timed publishes and exact uneven-room deliveries from the offered profile. It
checks that warmup and terminal markers do not inflate timed metrics, and
validates latency percentile ordering and finite observed-rate arithmetic at
the producer’s integer-nanosecond resolution. It checks that maximum sender
scheduling lag does not exceed the slowest scheduled-to-callback sample (with
one nanosecond of tolerance). The Linux unlimited soft-FD sentinel is allowed
as reported metadata (tested synthetically), not an allocation guarantee.

Input is capped at 16 KiB. The verifier uses standard input only and creates no
sockets or test workload. It does **not** establish report authenticity, source
commit, configuration provenance, hardware limits, report reproducibility,
Valkey behavior or a deployed SLO. Carry the exact commit/tree and execution
conditions separately. Historical reports without witnessed warmup or publish
call samples intentionally do not match this schema.

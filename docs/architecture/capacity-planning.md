# Capacity and load acceptance

For 30,000 receivers × 30 publications/s × 256 application bytes, the target is 900,000 deliveries/s and **1.8432 Gbps payload alone**. Add framing, TCP/TLS, keepalive, retries and fanout skew; ingress is not equal to copies sent. Upstream queue defaults aren't selected capacity settings: 30k × 1 MiB = about 29.3 GiB of queued payload allowance before overhead. Choose an explicit cap and validate.

Use synthetic loopback or approved isolated targets only. Run L1 1k → L2 10k → L3 30k → L4 50k → L5 100k → L6 500k → L7 1m with stop conditions. Separate load generator for actual capacity gates. Report TLS, commit, machine, test duration, room shapes, latency and message gap, CPU/RSS/connection, GC, p95/p99, queue and teardown; run soak before production, never label a larger target successful without data.

A single hot room requires 30 producer publications/s in the stipulated scenario; 30k separately active 1:1 streams have a very different ingress and persistence load. Don't multiply chat rates across all connection tiers. Treat 72h soak as its own profile; Sustaining the given 30k room rate for the entire soak would alone be roughly 59.7 TB application bytes. Track offered vs achieved, generator headroom, clock skew, and queue saturation. Target coverage 90% for core/security and 85% overall, alongside named assertions and reviewed skip reasons.

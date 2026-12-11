# Scalability architecture

Shard transport by node and route by tenant/channel. Local nodes fan out pre-serialized messages to their own clients; broker transfers once per subscribing node as applicable, not one backend write per receiver. Establish explicit queue byte quotas, deadline, subscription counts, disconnect threshold, backoff plus random jitter. Isolate hot room from small groups by metrics-driven budgets. Benchmark Protobuf and batching only after measured initial baseline.

At ingest rate r and k recipients, deliveries/s ≈ r·k; broker deliveries and actual wire bytes differ; CPU and TLS ceilings must be measured. Avoid locking all tenants behind a single queue; scoped coordination for auth only. Start one active region, design future multi-region routing without promising unneeded global ordering.

# Architecture principles

Boundaries before business code. Keep Go domain types independent of upstream protocol, SDK/driver and cloud vendor types. Acquire one task lease and scope a worktree/PR by module. Do not create speculative empty packages or fork dependency source.

Fail closed by default wherever a tenant, actor, resource or permission cannot be verified. Every cross-service operation has bounded time, payload and concurrency. Do not use Redis/Broker history as durable truth; distinguish server acceptance and user delivery. No per-recipient database query in a large room hot path. Don't infer public exposure, cloud cost, or actual capacity from a design.

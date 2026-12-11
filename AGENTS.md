# NexVox contributor and automation rules

Work only within NexVox. See [architecture](docs/architecture/system-overview.md), [implementation order](docs/architecture/implementation-order.md), and [acceptance](docs/architecture/acceptance.md). Keep business source held until architecture review. Domain imports stdlib only; types for Centrifuge/AWS/DB/HTTP stay in adapters. No dependency fork, paid core dependency or premature empty packages.

Source comments follow English, then Chinese. Public Go API receives useful GoDoc. Apply bounded clocks, cancellation, concurrency, backpressure and qualified durability. Tenant isolation and authorization deny by default; no secret logging. Only defensive tests and synthetic/approved targets. No unapproved AWS spend, credential exposure, production writes or bypass of branch rules.

Use a tracked issue, one worktree/branch lease and precise ownership. Before merging prove format, tests, vet/race and needed integration/performance, noting skips. Don't claim expected performance as measured. See [workflow](docs/development/workflow.md). Use .agents/skills/ for reusable playbooks; runtime discovery must be proven separately.

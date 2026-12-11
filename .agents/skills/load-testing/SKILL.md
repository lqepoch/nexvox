---
name: load-testing
description: Plan capacity for isolated targets in NexVox.
---

# load-testing

- **Use:** Plan capacity for isolated targets.
- **Inputs:** authorized host, offered load/transport, budgets.
- **Steps:** Ramp L1 before higher, split nodes/generators where feasible, record workload and stop thresholds.
- **Checks:** Distinguish host/GW/broker limits and failure amplification.
- **Output:** Rates, percentiles, resource and actual scope.
- **Tests:** steady/hot-room/slow/reconnect/soak only when approved.
- **Risk / prohibited:** No production traffic or claimed unrun levels.
- **Reference:** https://pkg.go.dev/net/http/httptest

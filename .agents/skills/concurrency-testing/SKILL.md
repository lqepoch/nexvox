---
name: concurrency-testing
description: Review concurrent or stateful operations in NexVox.
---

# concurrency-testing

- **Use:** Review concurrent or stateful operations.
- **Inputs:** state transition matrix and supported clock.
- **Steps:** Use fake clocks, bounded deadlines and deterministic barriers to exercise transitions.
- **Checks:** Check races, cancellation, cleanup and no leaked workers.
- **Output:** Race output with candidate hash and failure details.
- **Tests:** go test -race, cancel, duplicate and outbox tests.
- **Risk / prohibited:** No sleeps as sole proof or hiding flaky tests.
- **Reference:** https://go.dev/doc/articles/race_detector

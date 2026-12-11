---
name: performance-optimization
description: Investigate measured bottleneck in NexVox.
---

# performance-optimization

- **Use:** Investigate measured bottleneck.
- **Inputs:** baseline target, input distribution, profile and commit.
- **Steps:** Separate ingest, fan-out, local transport and broker limits; test one change at a time.
- **Checks:** Check backlog, tail, CPU/RSS and GC before/after.
- **Output:** Reproducible measured report, regressions named.
- **Tests:** repeat representative runs and compare.
- **Risk / prohibited:** No synthetic extrapolation labeled capacity proof.
- **Reference:** https://go.dev/doc/diagnostics

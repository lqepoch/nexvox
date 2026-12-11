---
name: code-review
description: Review a change for integration in NexVox.
---

# code-review

- **Use:** Review a change for integration.
- **Inputs:** exact PR diff, ADR and evidence.
- **Steps:** Trace inputs to authority, read error paths and test through real entrypoint.
- **Checks:** Read dependency diffs and untested claims; check bilingual comments.
- **Output:** Findings and independent approval/rejection reasons.
- **Tests:** run affected tests and inspect candidate SHA.
- **Risk / prohibited:** Don't use review as authorization bypass.
- **Reference:** https://docs.github.com/en/pull-requests/collaborating-with-pull-requests/reviewing-changes-in-pull-requests

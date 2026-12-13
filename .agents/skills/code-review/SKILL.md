---
name: code-review
description: Review a change for integration in NexVox.
---

# code-review

- **Use:** Review a change for integration.
- **Inputs:** exact PR diff, ADR and evidence.
- **Steps:** Do a fresh [post-implementation self-review](../../../docs/development/workflow.md#independent-post-implementation-self-review) over the full exact-head diff after implementation. Compare to the approved design; trace actual access and lifecycle; inspect error paths, enqueued work, compatibility, cleanup, tests and deletions.
- **Checks:** Check independent negative cases, resource bounds, unused layers, dependency drift, English-first bilingual comments and unverified claims. Do not delegate or call this an outside approval.
- **Output:** Findings and independent approval/rejection reasons.
- **Tests:** run affected tests and inspect candidate SHA.
- **Risk / prohibited:** Don't use review as authorization bypass.
- **Reference:** https://docs.github.com/en/pull-requests/collaborating-with-pull-requests/reviewing-changes-in-pull-requests

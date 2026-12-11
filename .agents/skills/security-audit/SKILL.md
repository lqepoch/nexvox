---
name: security-audit
description: Review a security-critical PR in NexVox.
---

# security-audit

- **Use:** Review a security-critical PR.
- **Inputs:** threat model, diff and synthetic approved target.
- **Steps:** Check tenant boundaries and fail-closed permissions by reviewing code and local rejection tests.
- **Checks:** Verify redaction, least privilege, dependency risks and bounded input.
- **Output:** Findings with owner and defensive fix criteria.
- **Tests:** negative permission/malformed-input tests only.
- **Risk / prohibited:** No exploit development, external testing or disclosure of secrets.
- **Reference:** https://go.dev/security/

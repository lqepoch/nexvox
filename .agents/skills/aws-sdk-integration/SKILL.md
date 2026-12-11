---
name: aws-sdk-integration
description: Add an AWS service port in NexVox.
---

# aws-sdk-integration

- **Use:** Add an AWS service port.
- **Inputs:** scope, approved resource boundary, exact SDK version.
- **Steps:** Define narrow port and use default credential chain; set timeouts, bounded retries.
- **Checks:** Distinguish server and cloud control SDK, redact credentials.
- **Output:** Adapter contract + version and local/real evidence labels.
- **Tests:** fake-interface unit and approved sandbox integration separately.
- **Risk / prohibited:** No paid resources, hardcoded creds or arbitrary endpoints.
- **Reference:** https://github.com/aws/aws-sdk-go-v2

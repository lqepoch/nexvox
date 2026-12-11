---
name: gamelift-deployment
description: Validate a GameLift topology in NexVox.
---

# gamelift-deployment

- **Use:** Validate a GameLift topology.
- **Inputs:** deployment type, network/LB mapping, budget approval.
- **Steps:** Separate control and lifecycle APIs; test readiness, drain and network reachability.
- **Checks:** Verify support container and peering limitations; no per-chat player slot.
- **Output:** Pinned runtime matrix and evidence gaps.
- **Tests:** approved managed EC2 proof, container separately.
- **Risk / prohibited:** No fleets or other cost before approval.
- **Reference:** https://docs.aws.amazon.com/gameliftservers/latest/developerguide/gamelift-sdk-server-resources.html

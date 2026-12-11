---
name: valkey-architecture
description: Select broker/cache/recovery settings in NexVox.
---

# valkey-architecture

- **Use:** Select broker/cache/recovery settings.
- **Inputs:** actual command compatibility and connection options.
- **Steps:** Use short history/presence; test two nodes, TLS and failover.
- **Checks:** Check bounded retention and explicit gaps; managed auth separate.
- **Output:** Measured failover/recovery matrix.
- **Tests:** real isolated broker and cross-node cases.
- **Risk / prohibited:** Pub/Sub is not durable, no assumption IAM implies network.
- **Reference:** https://valkey.io/topics/pubsub/

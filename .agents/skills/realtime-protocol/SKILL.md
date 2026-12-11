---
name: realtime-protocol
description: Change message or client contract in NexVox.
---

# realtime-protocol

- **Use:** Change message or client contract.
- **Inputs:** version, compatibility target, status mapping.
- **Steps:** Model accepted/persisted/published/delivered/read and replay differences.
- **Checks:** Check negotiation, bounded wire and tested cursor scope.
- **Output:** Protocol fixtures with versions and SDK matrix.
- **Tests:** old/new interop before expanding Protobuf.
- **Risk / prohibited:** No claims on SDK not run, no internal APIs exposed.
- **Reference:** https://centrifugal.dev/docs/transports/client_protocol

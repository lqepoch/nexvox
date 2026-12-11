---
name: centrifuge-integration
description: Change WebSocket, history, presence or broker callback in NexVox.
---

# centrifuge-integration

- **Use:** Change WebSocket, history, presence or broker callback.
- **Inputs:** exact pinned API and action policy.
- **Steps:** Wire adapter to existing authorization; use upstream WS and test synthetic clients separately.
- **Checks:** Verify subscribe/publish/history/reconnect/slow client behavior independently.
- **Output:** Version pin, proof transcript and rollback.
- **Tests:** real loopback WSS, two-node when applicable.
- **Risk / prohibited:** No fork, no PRO assumptions or raw unguarded publish.
- **Reference:** https://pkg.go.dev/github.com/centrifugal/centrifuge@v0.40.1

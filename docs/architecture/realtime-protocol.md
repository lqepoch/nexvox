# Realtime protocol

v1 WebSocket uses upstream Centrifuge JSON initially; expose first-class REST v1/gRPC nexvox.v1 use cases, not arbitrary upstream commands. Use bounded framing, explicit client credit/queue limits, keepalive and jitter. Use upstream protocol SDK/config where supported; protobuf interoperability is a separately measured gate. The domain mutation succeeds only after the intended acceptance fence. Send immutable message ID and precise state: accepted, persisted, published, application-delivered (where ack exists), read only where an explicit receipt exists.

Retries of (tenant, actor, operation, idempotency key) replay prior result iff canonical payload digest matches; mismatch conflicts. Upstream epoch/offset is a recovery cursor, not the durable ID. Stable errors expose reason categories and retryability; use same unauthorized behavior in every transport. Upgrade with negotiated versions and dual-version compatibility tests. [Official client protocol](https://centrifugal.dev/docs/transports/client_protocol).

For the initial Go load harness, evaluate the official `centrifuge-go` v0.13.0 client: its [pinned module](https://raw.githubusercontent.com/centrifugal/centrifuge-go/v0.13.0/go.mod) and the server's current candidate share `centrifugal/protocol v0.23.1`. The compatible dependency pins do not replace real SDK acceptance.

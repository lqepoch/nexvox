# System overview

NexVox is a cross-engine game messaging service. The main deployable is a Go modular monolith per realtime node; the data plane scales independently of player simulation. It uses the embedded MIT Centrifuge library, not a fork or a paid Centrifugo distribution.

**Request path:** game server authenticates player context → NexVox accepts an IdP access token and authoritative player/tenant/world binding → a short-lived session grants narrow operations → WebSocket transport and developer HTTP/gRPC invoke the same use cases → authorized deliveries enter the broker; durable messages additionally commit a storage outbox. Durable storage, live node state and IdP identity are different authorities.

Start single-region and multi-node capable, then prove ECS/EC2 and GameLift integration separately. Implement a local vertical slice before AWS resource integration. Read [component boundaries](component-design.md), [acceptance](acceptance.md), [dependency graph](implementation-order.md), and [decisions](../adr/README.md).

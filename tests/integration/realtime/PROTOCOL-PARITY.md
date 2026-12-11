# JSON and Protobuf WebSocket parity

```sh
go test -mod=readonly -race ./tests/integration/realtime -run '^TestCentrifugeProtocolParity$' -count=20 -timeout=60s
```

The test uses the pinned upstream Centrifuge protocol codecs. It negotiates the exact stock WebSocket subprotocols `centrifuge-json` (text frames) and `centrifuge-protobuf` (binary frames) against the same ephemeral IPv4 loopback listener. The Protobuf codec implements upstream's length-delimited framing and supports batches in a single WebSocket message. No application protocol or payload-format change is introduced: the publication payload is the same JSON byte sequence in both modes.

Both clients exercise verified connect, tenant-bound subscriptions, trusted server publication containing nested and UTF-8 data, rejected unverified connect, rejected foreign/unqualified subscriptions, rejected raw publish, and a normal WebSocket close. This proves the pinned Go/server wire contract on localhost; it does not certify browser, C++ or C# SDKs, TLS, broker topology or throughput.

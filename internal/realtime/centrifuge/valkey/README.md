# Valkey broker attachment

Create a Centrifuge node, attach before calling `Node.Run`, then shut down the node before closing the returned shard. If attachment or the node's startup fails, do not serve realtime traffic or silently switch to the in-memory broker. All nodes in one deployment share the namespace, broker topology, and sharded Pub/Sub partition count; changing partition count changes key/channel mapping and needs an explicit migration plan.

Non-local connections require validated TLS. Plaintext is opt-in, standalone, and restricted to a literal loopback IP. An optional server-owned credentials callback is passed to Centrifuge; no credentials belong in endpoint strings. Bounded broker history and presence are not durable business message or membership state.

Ordinary tests validate config and fail-closed broker startup. For actual broker verification, supply an official checksum-verified Valkey executable; no preexisting broker is contacted:

```sh
NEXVOX_VALKEY_SERVER=/absolute/path/to/valkey-server go test -mod=readonly -race -v ./internal/realtime/centrifuge/valkey -count=5 -timeout=60s
```

The optional test launches its own authenticated standalone process with synthetic credentials and persistence disabled at an ephemeral loopback address, starts two Centrifuge nodes, and verifies fanout, shared presence, bounded history, reconnect recovery, and explicit errors after stopping the broker. It does not prove TLS interoperability, managed IAM, Valkey Cluster slots/sharded Pub/Sub, primary failover, large-scale behavior, or integration with the shared application composition root.

## Owned TLS cluster evidence

The opt-in `NEXVOX_VALKEY_TLS_CLUSTER_SERVER` must point to the exact
`valkey-server` member of the already pinned Valkey 9.2.2 archive.
The fixture verifies the executable digest before starting three private
literal-IPv4 loopback primaries; it uses its own short-lived mTLS identity.
It checks that all slots are covered by the three known primaries, and that
two NexVox application nodes deliver qualified WebSocket publications across
three independently witnessed primary-owned shard routes. Untrusted roots,
missing client identity and plaintext are rejected. This is an owned fixture,
not hard egress isolation, failover, production activation or capacity proof.

可选的 TLS 集群测试使用已校验的 Valkey 9.2.2 本地二进制、三个仅回环的主节点和临时双向 TLS。它验证实际分片路由和双节点投递，不代表生产部署、故障转移或容量验收。

The same opt-in executable also exercises a planned role handoff with a fourth
owned TLS node. After witnessing replication readiness, the fixture requests an
ordinary coordinated handoff and waits for every peer to report the new slot
owner and an intact slot map. Fresh NexVox nodes and WebSocket subscriptions
then prove new routing on moved and unchanged ranges. No abrupt failure, old
client recovery, in-flight survival or capacity guarantee is asserted.

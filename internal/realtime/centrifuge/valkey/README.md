# Valkey broker attachment

Create a Centrifuge node, attach before calling `Node.Run`, then shut down the node before closing the returned shard. If attachment or the node's startup fails, do not serve realtime traffic or silently switch to the in-memory broker. All nodes in one deployment share the namespace, broker topology, and sharded Pub/Sub partition count; changing partition count changes key/channel mapping and needs an explicit migration plan.

Non-local connections require validated TLS. Plaintext is opt-in, standalone, and restricted to a literal loopback IP. An optional server-owned credentials callback is passed to Centrifuge; no credentials belong in endpoint strings. Bounded broker history and presence are not durable business message or membership state.

Ordinary tests validate config and fail-closed broker startup. For actual broker verification, supply an official checksum-verified Valkey executable; no preexisting broker is contacted:

```sh
NEXVOX_VALKEY_SERVER=/absolute/path/to/valkey-server go test -mod=readonly -race -v ./internal/realtime/centrifuge/valkey -count=5 -timeout=60s
```

The optional test launches its own authenticated standalone process with synthetic credentials and persistence disabled at an ephemeral loopback address, starts two Centrifuge nodes, and verifies fanout, shared presence, bounded history, reconnect recovery, and explicit errors after stopping the broker. It does not prove TLS interoperability, managed IAM, Valkey Cluster slots/sharded Pub/Sub, primary failover, large-scale behavior, or integration with the shared application composition root.

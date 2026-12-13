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

## Retained application instances in sharded mode remain unqualified

A bounded diagnostic trial kept the same two idle NexVox application instances
through the planned local mTLS handoff. After all four Valkey peers agreed on
the new slot owner, a fresh WebSocket upgrade and CONNECT succeeded. The
moved-route SUBSCRIBE then closed before any subscription reply with the
pinned Centrifuge [generic server error (3004)](https://github.com/centrifugal/centrifuge/blob/79c893e8692d5caf29e4c1e5983191e6e5ee3530/disconnect.go#L67-L70).
No application publication was attempted in that path. The fresh-application
control against the same changed topology still delivered new messages.

This observation does not establish the underlying broker or adapter cause,
message loss, old-socket recovery or automatic failover behavior. Keep
retained-instance delivery out of the supported handoff scope until a bounded
test observes successful subscription and exact new delivery on the moved
route without replacing the application instances or retrying publications.

保留原 NexVox 实例的试验在新连接订阅阶段结束，未触发发布；同一拓扑下的新实例对照仍可投递。仅据此不判断原因或丢消息，也不把原实例恢复纳入支持范围。

The planned-withdraw rehearsal takes a different path from retained instances:
it observes real pre-handoff messages, shuts down both owned application hosts,
and requires successful bounded waits and both literal listeners refusing
connections before requesting the ordinary role handoff. After all Valkey peers
agree, fresh hosts prove new messages on the same moved and control routes.
This verifies the tested maintenance order, not continuity of old sockets,
in-flight drain, a production runbook qualification, or an outage SLO.


## Ordinary Pub/Sub during a planned TLS cluster handoff

Run the separate ordinary-mode case on Linux amd64 with the same pinned
native executable, without changing any runtime default:

```text
NEXVOX_VALKEY_TLS_CLUSTER_SERVER=/absolute/path/to/valkey-server go test -mod=readonly -race -v ./internal/realtime/centrifuge/valkey -run '^TestLocalValkeyTLSOrdinaryRetainedHandoff$' -count=3 -timeout=85s
```

Both NexVox applications and an old subscription stay up throughout a
coordinated role-and-slot handoff. Valkey reports the exact ordinary channel
slots, one in the range that moves and one in a control range that stays put.
Test publications are witnessed on both before and after handoff, followed by
new subscriptions and one exact shared marker on the retained and new sockets.
On pinned Centrifuge v0.40.1 and Valkey 9.2.2, three local race runs passed.
The demoted primary hosted the witnessed ordinary subscription for the moved
route before handoff in one of those exact-range runs. This is not a sharded Pub/Sub recovery
fix, abrupt failure test, capacity measurement or production adoption.

### Owned protected loopback profile

The opt-in protected World host may use the typed standalone loopback profile
with an exact literal endpoint, explicit CA trust, TLS 1.3, endpoint-bound
nonempty authentication, and an independent `protected-world-` namespace.
It requires active audience and session-freshness owners. It does not enable
the publisher, ordinary namespace fallback, remote broker addresses,
production deployment, or a claim about managed ElastiCache behavior.

## Owned named-primary replacement diagnostic

The signed local integration launcher with the pinned Valkey archive also
runs a Linux amd64 native diagnostic of stock standalone broker behavior.
Two original app hosts continue running while an isolated child process
resolver changes one verified TLS name between two literal loopback addresses.
TLS 1.3 and mutual authentication are required. Publishing during the
outage must fail. The retained and fresh clients then receive exact new
messages, with no extra terminal frame inside the bounded observation window.
No shared resolver files or production defaults change. This is not
replicated data, managed ElastiCache failover, cluster recovery, scalability,
or a production downtime guarantee.

### Owned TLS replica promotion before the named endpoint moves

The same pinned Go launcher includes a separate diagnostic of a pre-synced
Valkey replica. The fixture writes a synthetic key, observes that exact key
and healthy replication on the second TLS process, stops the original
process, and only then explicitly promotes the replica. The fixture checks
that the replicated key is still readable before changing its isolated DNS
answer. Both original applications remain running and the retained and a
fresh native WebSocket receive the test markers, with a bounded terminal
duplicate check. TLS protects the broker connection; the locally held
WebSockets are separate from any public TLS edge.

This verifies owned explicit promotion and DNS reconnection, not an
automatic primary election, Sentinel, ElastiCache, application delivery
during the outage, or production throughput. Do not count the replication
seeding time as failover time or treat the replicated test key as durable
Pub/Sub.

## Managed receive-only gateway boundary

The managed broker slot is a distinct typed attachment, not a fallback for the
ordinary broker or signed-loopback profile. It requires an independently reviewed
standalone EC2 workload, exact TLS primary hostname and port, and explicit
private peer subnets. The AWS adapter additionally checks the same workload
owns the DynamoDB gateway target. TLS validates the primary hostname before the
pinned driver calls for credentials; the callback checks the resolved socket
address and does not re-resolve DNS. The platform must enforce approved private
egress independently.

The attachment checks the resulting topology after upstream discovery and only
accepts standalone mode. This is not a no-discovery guarantee. The IAM token's
refresh schedule is delivered to the driver; the driver's background AUTH
ignores its response, so a callback or timer does not prove successful managed
reauthentication, retained subscriptions, or availability. The managed slot
does not grant application publish authority. No managed listener is mounted.

# Realtime forced logout: next proof

## Current boundary

The localhost JSON and Protobuf tests prove server-side credential expiry, denial of a subscribe that crosses expiry, and refusal to reconnect with the expired credential. An already-open socket rechecks current policy on a **new** subscribe; a revoked credential cannot reconnect, and an in-band refresh cannot change its tenant. This does not remove an already-admitted subscription when policy changes.

The pinned Centrifuge v0.40.1 [`Node.Disconnect`](https://github.com/centrifugal/centrifuge/blob/v0.40.1/node.go) has no context and synchronously publishes broker control **before** local closure; on control failure it returns without the local kick. The public controller contract has no caller deadline and the [Redis control implementation](https://github.com/centrifugal/centrifuge/blob/v0.40.1/broker_redis.go) uses its own background context. The [hub](https://github.com/centrifugal/centrifuge/blob/v0.40.1/hub.go) enumerates user sockets and requests asynchronous closure for each. The current adapter does not bound that per-user set. Wrapping this call in a timeout would not cancel underlying work or establish completion.

## Design gate

- Persist a monotonic revocation generation first, under an exact typed tenant/account key (and typed session when the revocation affects only one session). Treat unavailable authority or older generation as denial at reconnect and new subscription. Recheck the generation after registration so an in-flight connect cannot sneak past revocation. Neither a close request nor a broker acknowledgement is a durable mutation.
- Own a bounded per-node registry of authenticated connections with explicit per-principal and total admission caps. Establish a local per-connection close contract with an enforced deadline and bounded work/queue, independent of broker Pub/Sub. Saturation, deadlines and incomplete closure must be observable failures; never spawn an uncancelable task per request or handle an arbitrary user-supplied scope.
- Deliver revocation notifications through a durable retryable path carrying the generation; consume idempotently and reconcile registered sessions against authority to cover missed or reordered notifications. A failed notification must not prevent the local rejection fence. Document the handling of already queued or in-flight frames separately; do not promise immediate global removal.

## Acceptance evidence

Measure commit-to-fence and commit-to-close-acknowledgement separately. Test a same-name account in a different tenant staying live, duplicate and reordered generations, a lost notification followed by reconciliation, expiry concurrent with close, canceled/over-budget close, reconnect during revocation, and broker/authority failure. Run with multiple sockets at the configured admission limit and prove workers and registry entries return to baseline. Report observed latency percentiles, timeout counts, and any frames already queued before the fence. These are future gates, not claims about the current adapter or a managed cluster.

# Centrifuge loopback delivery smoke

Run from the repository root:

```sh
go test -mod=readonly -v ./tests/integration/realtime -run '^TestCentrifugeBoundedSmoke$' -count=1 -timeout=20s
go test -mod=readonly -race ./tests/integration/realtime -count=20 -timeout=2m
```

The fixture binds TCP only to an ephemeral `127.0.0.1` port. It accepts no host or load parameters, uses only synthetic credentials, and limits the total run and connection lifetimes. It checks 16 JSON WebSocket subscribers across two tenants using the same world and channel aliases. Every client must be denied access to the other tenant. A server publisher sends 64 sequentially identified messages per tenant. Each subscriber reconciles the exact sequence set up to a terminal marker, rejecting missing, duplicate, or foreign deliveries. The expected data count is 1,024; terminal markers don't contribute samples.

Latency measures the local monotonic interval from starting a publication to decoding its WebSocket frame. The output reports nearest-rank percentiles and max for this burst only. It isn't a benchmark for external endpoints, TLS, managed brokers, multiple nodes, sustained throughput, or any L1–L7 capacity tier. Protocol fidelity here covers JSON; a separately verified Protobuf or official browser client run can extend it.

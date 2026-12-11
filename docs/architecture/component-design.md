# Component boundaries

| Boundary | Owns | Allowed imports |
|---|---|---|
| internal/domain | IDs, invariants and policy values | stdlib |
| internal/service | use cases and outbound ports | domain |
| internal/realtime/centrifuge | transport callbacks, queue and broker glue | service/domain, Centrifuge |
| internal/api/http and grpc | decoding, status and request limits | service/domain, protocol contracts |
| internal/infrastructure | memory, AWS, Valkey adapters | service ports/domain, pinned SDKs |
| internal/platform | standalone and GameLift lifecycle | application lifecycle contract, adapter APIs |
| internal/app and cmd | composition, signal and dependency wiring | modules above |

Reserve api/proto, api/openapi, sdk, deploy, tests, benchmarks and docs. Only introduce packages on first real need. Production import direction is checked by automated tests during foundation. Go tests sit with package; tests/ covers integration, contract, e2e, security and load. Dependencies are pushed to edges; interfaces live with consumers.
